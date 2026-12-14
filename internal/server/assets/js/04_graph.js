(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { trim, glyphIdForBucket, sentenceCase, formatStatusLabel, isGhostTaskStatus } = N.fmt;
  const isGhostBucket = (b) => (typeof isGhostTaskStatus === 'function'
    ? isGhostTaskStatus(b)
    : ['skipped', 'cancelled', 'superseded', 'bypassed'].includes(String(b || '').trim().toLowerCase()));
  const setAttrs = N.dom?.setAttrs || ((el, attrs) => {
    for (const [k, v] of Object.entries(attrs || {})) if (v != null) el.setAttribute(k, String(v));
    return el;
  });
  const svgEl = N.dom?.svgEl || ((tag, attrs = {}, txt) => {
    const el = setAttrs(document.createElementNS('http://www.w3.org/2000/svg', tag), attrs);
    if (txt !== undefined) el.textContent = txt;
    return el;
  });

  const RECOVERY_STATUS_RANK = { accepted: 4, reviewed: 3, reported: 2, active: 1 };
  const clearEl = (el) => {
    while (el?.firstChild) el.removeChild(el.firstChild);
  };
  const addSvg = (p, tag, attrs, txt) => p.appendChild(svgEl(tag, attrs, txt));
  const addTip = (p, txt) => addSvg(p, 'title', {}, txt);
  const addSpecs = (p, specs) => specs.forEach(([t, a, x]) => addSvg(p, t, a, x));
  const showEl = (el, on) => {
    if (el) el.style.display = on ? '' : 'none';
  };
  const glyphIdForNode = (b, o = {}) => (
    b === 'superseded' ? 'g-superseded'
    : b === 'bypassed' ? 'g-skipped'
    : (b === 'waiting_hold' || b === 'hold') ? 'g-hold'
    : glyphIdForBucket(b, o)
  );
  const isHotBucket = (b) => b === 'running' || b === 'blocked' || b === 'failed';
  const tx = (x, y) => `translate(${x},${y})`;
  const mkPill = (p, cls, tipTxt, w, h, rx, tCls, txX, txY, extra = {}) => {
    const g = addSvg(p, 'g', { class: cls, ...extra, style: 'display:none' });
    return { g, tip: addTip(g, tipTxt), bg: addSvg(g, 'rect', { class: `${cls.split('-').slice(0, 2).join('-')}-bg`, width: w, height: h, rx }), txt: addSvg(g, 'text', { class: tCls, x: txX, y: txY }) };
  };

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
  let dockClipSeq = 0;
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
        label: `${humanizeTaskTitle(t.title || t.name || '') || t.name || 'Task'} · ${t.bucket || 'pending'}`,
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
    const dy = Math.max(14, Math.abs(y2 - y1) * 0.48);
    return { d: `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`, lx: (x1 + x2) / 2, ly: (y1 + y2) / 2 };
  }
  function populateGlyphHost(host, glyphId) {
    clearEl(host);
    if (glyphId === 'g-running') {
      return addSpecs(host, [
        ['circle', { cx: 6, cy: 6, r: 4.1, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.35, opacity: 0.24 }],
        ['path', { class: 'glyph-spinner-arc', d: 'M6 1.9A4.1 4.1 0 1 1 2.2 7.5', fill: 'none', stroke: 'currentColor',
          'stroke-width': 1.6, 'stroke-linecap': 'round' }],
        ['circle', { class: 'glyph-spinner-static', cx: 6, cy: 6, r: 1.8, fill: 'currentColor' }],
      ]);
    }
    if (glyphId === 'g-superseded') {
      const st = { fill: 'none', stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' };
      return addSpecs(host, [['path', { ...st, d: 'M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2' }], ['path', { ...st, d: 'M7.1 5.8L9.5 8L7.1 10.2' }]]);
    }
    if (glyphId === 'g-hold' || glyphId === 'g-pause') {
      return addSpecs(host, [
        ['circle', { cx: 6, cy: 6, r: 4.3, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.25, opacity: 0.55 }],
        ['line', { x1: 4.6, y1: 4.1, x2: 4.6, y2: 7.9, stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round' }],
        ['line', { x1: 7.4, y1: 4.1, x2: 7.4, y2: 7.9, stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round' }],
      ]);
    }
    addSvg(host, 'use', { width: 12, height: 12, href: `#${glyphId}` });
  }

  const NUM_GLYPHS_3X5 = {
    0: [7, 5, 5, 5, 7], 1: [2, 6, 2, 2, 7], 2: [7, 1, 7, 4, 7], 3: [7, 1, 7, 1, 7], 4: [5, 5, 7, 1, 1],
    5: [7, 4, 7, 1, 7], 6: [7, 4, 7, 5, 7], 7: [7, 1, 1, 1, 1], 8: [7, 5, 7, 5, 7], 9: [7, 5, 7, 1, 7],
  };
  function bitmapNumPath(numStr, startX, startY, s = 0.8) {
    let [d, cx] = ['', startX];
    for (const ch of String(numStr ?? '').trim()) {
      const rows = NUM_GLYPHS_3X5[ch];
      if (!rows) continue;
      rows.forEach((bits, r) => {
        for (let c = 0; c < 3; c++) {
          if (bits & (1 << (2 - c))) d += `M${(cx + c * s).toFixed(2)},${(startY + r * s).toFixed(2)}h${s}v${s}h-${s}z`;
        }
      });
      cx += 4 * s;
    }
    return d;
  }
  function novaPath(cx, cy, r, pinch = 0.27) {
    const d = r * pinch * Math.SQRT1_2;
    const f = (v) => v.toFixed(2);
    return `M ${cx} ${cy - r} L ${f(cx + d)} ${f(cy - d)} L ${cx + r} ${cy} L ${f(cx + d)} ${f(cy + d)} `
      + `L ${cx} ${cy + r} L ${f(cx - d)} ${f(cy + d)} L ${cx - r} ${cy} L ${f(cx - d)} ${f(cy - d)} Z`;
  }
  function boltPath(x, y, w, h) {
    const p = (fx, fy) => `${(x + fx * w).toFixed(2)},${(y + fy * h).toFixed(2)}`;
    return `M${p(0.58, 0)} L${p(0, 0.56)} L${p(0.45, 0.56)} L${p(0.36, 1)} L${p(1, 0.42)} L${p(0.54, 0.42)}Z`;
  }
  const VECTOR_SYMBOL_GLYPHS = {
    '3': { w: 5.0, d: 'M0.6,1.3 C1.2,0.4 2.1,0.2 3.0,0.2 C4.1,0.2 4.7,0.9 4.7,2.0 C4.7,3.1 3.9,3.9 2.6,4.0 H1.8 '
      + 'M2.6,4.0 C4.1,4.1 4.9,4.9 4.9,6.1 C4.9,7.4 4.0,8.2 2.7,8.2 C1.6,8.2 0.8,7.7 0.4,6.9' },
    A: { w: 5.8, d: 'M0.4,8.2 L2.9,0.2 L5.4,8.2 M1.2,5.6 H4.6' },
    B: { w: 5.4, d: 'M0.5,0.2 V8.2 H3.4 C4.7,8.2 5.1,7.3 5.1,6.2 C5.1,5.0 4.5,4.1 3.2,4.1 H0.5 '
      + 'M0.5,0.2 H3.2 C4.4,0.2 4.9,1.0 4.9,2.1 C4.9,3.2 4.3,4.1 3.2,4.1' },
    C: { w: 5.4, d: 'M5.0,1.4 C4.5,0.5 3.6,0.2 2.7,0.2 C1.1,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.1,8.2 2.7,8.2 C3.7,8.2 4.6,7.8 5.0,6.9' },
    E: { w: 5.0, d: 'M4.6,0.2 H0.5 V8.2 H4.7 M0.5,4.1 H4.0' },
    F: { w: 4.8, d: 'M4.5,0.2 H0.5 V8.2 M0.5,4.1 H3.9' },
    G: { w: 5.8, d: 'M5.1,1.4 C4.6,0.5 3.7,0.2 2.8,0.2 C1.1,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.1,8.2 2.9,8.2 C4.2,8.2 5.2,7.3 5.2,5.8 V4.5 H3.1' },
    H: { w: 5.4, d: 'M0.5,0.2 V8.2 M4.9,0.2 V8.2 M0.5,4.1 H4.9' },
    K: { w: 5.4, d: 'M0.5,0.2 V8.2 M4.9,0.3 L0.7,4.3 L5.0,8.2' },
    L: { w: 4.6, d: 'M0.5,0.2 V8.2 H4.4' },
    N: { w: 5.6, d: 'M0.5,8.2 V0.2 L5.1,8.2 V0.2' },
    O: { w: 5.8, d: 'M2.9,0.2 C1.2,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.2,8.2 2.9,8.2 C4.6,8.2 5.5,6.6 5.5,4.2 C5.5,1.8 4.6,0.2 2.9,0.2 Z' },
    P: { w: 5.2, d: 'M0.5,8.2 V0.2 H3.2 C4.4,0.2 5.0,1.0 5.0,2.3 C5.0,3.6 4.4,4.4 3.2,4.4 H0.5' },
    S: { w: 5.2, d: 'M4.7,1.4 C4.3,0.5 3.5,0.2 2.5,0.2 C1.2,0.2 0.4,1.0 0.4,2.1 C0.4,3.3 1.4,3.8 2.7,4.2 '
      + 'C4.1,4.6 4.9,5.2 4.9,6.3 C4.9,7.5 3.9,8.2 2.5,8.2 C1.4,8.2 0.6,7.7 0.3,6.8' },
    T: { w: 5.4, d: 'M0.3,0.2 H5.1 M2.7,0.2 V8.2' },
    X: { w: 5.4, d: 'M0.4,0.2 L5.0,8.2 M5.0,0.2 L0.4,8.2' },
    a: { w: 4.6, d: 'M0.8,3.4 C1.4,2.7 2.4,2.5 3.2,2.8 C3.9,3.1 4.2,3.8 4.2,4.8 V8.2 '
      + 'M4.2,5.2 C2.9,5.0 0.4,5.2 0.4,6.7 C0.4,7.8 1.3,8.3 2.3,8.2 C3.2,8.1 3.8,7.6 4.2,6.9' },
    e: { w: 4.8, d: 'M0.4,5.4 H4.5 C4.5,3.7 3.6,2.6 2.4,2.6 C1.1,2.6 0.3,3.8 0.3,5.4 C0.3,7.2 1.2,8.2 2.6,8.2 C3.5,8.2 4.1,7.8 4.5,7.2' },
    g: { w: 4.8, d: 'M4.3,2.7 V7.9 C4.3,9.5 3.4,10.2 2.1,10.2 C1.3,10.2 0.7,9.8 0.4,9.2 '
      + 'M4.3,5.2 C4.3,3.7 3.4,2.6 2.2,2.6 C1.0,2.6 0.3,3.7 0.3,5.3 C0.3,6.9 1.0,7.9 2.2,7.9 C3.2,7.9 3.9,7.2 4.3,6.1' },
    i: { w: 2.0, d: 'M1.0,2.8 V8.2 M1.0,0.4 V0.7' },
    l: { w: 2.0, d: 'M1.0,0.2 V8.2' },
    o: { w: 4.8, d: 'M2.4,2.6 C1.1,2.6 0.3,3.8 0.3,5.4 C0.3,7.0 1.1,8.2 2.4,8.2 C3.7,8.2 4.5,7.0 4.5,5.4 C4.5,3.8 3.7,2.6 2.4,2.6 Z' },
    p: { w: 4.8, d: 'M0.5,2.7 V10.2 M0.5,4.9 C0.9,3.5 1.7,2.6 2.7,2.6 C3.9,2.6 4.5,3.7 4.5,5.3 C4.5,6.9 3.8,8.0 2.7,8.0 C1.7,8.0 0.9,7.2 0.5,6.0' },
    r: { w: 3.4, d: 'M0.6,2.7 V8.2 M0.6,4.5 C1.1,3.2 2.0,2.6 3.1,2.7' },
  };
  function vectorSymbolPaths(text, cx, baselineY) {
    const specs = Array.from(String(text || '').trim(), (ch) => VECTOR_SYMBOL_GLYPHS[ch]).filter(Boolean);
    if (!specs.length) specs.push(VECTOR_SYMBOL_GLYPHS.E);
    const gap = 1.6;
    const totalW = specs.reduce((s, g, i) => s + g.w + (i > 0 ? gap : 0), 0);
    let x = cx - totalW / 2;
    return specs.map((g) => {
      const item = { d: g.d, x, y: baselineY - 8.4 };
      x += g.w + gap;
      return item;
    });
  }

  const OCT_PTS = '7,1.1 17,1.1 22.9,7 22.9,17 17,22.9 7,22.9 1.1,17 1.1,7';
  const VEC_STYLE = 'stroke:var(--model-ink,currentColor)';

  const OCT_SHEEN = '8.1,3.2 15.9,3.2 20.8,8.1 20.8,15.9 15.9,20.8 8.1,20.8 3.2,15.9 3.2,8.1';
  const BADGE_ORBIT_BASE = { cx: 12, cy: 12, 'stroke-width': 0.9 };

  // ==================== 3D GYROSCOPIC PRECESSION ENGINE (REAL PLASMA) ====================
  const GYRO_PLANES_PRESET = {
    h: [
      { rFrac: 0.35, count: 1, tiltX: 0.98, tiltZ: -0.52, speed: 2.35, prec: 0.22, lum: 1.0, outer: true },
    ],
    ne: [
      { rFrac: 0.175, count: 2, tiltX: 1.10, tiltZ: 0.20,  speed: 3.1,   prec: -0.18, lum: 0.60, outer: false },
      { rFrac: 0.365, count: 4, tiltX: 0.92, tiltZ: -0.68, speed: 1.55,  prec: 0.14,  lum: 1.0,  outer: true },
      { rFrac: 0.365, count: 4, tiltX: 0.92, tiltZ: 0.89,  speed: -1.55, prec: 0.14,  lum: 1.0,  outer: true },
    ],
    ti: [
      { rFrac: 0.120, count: 2, tiltX: 1.05, tiltZ: 0.0,   speed: 3.6,   prec: -0.20, lum: 0.38, outer: false },
      { rFrac: 0.205, count: 4, tiltX: 0.88, tiltZ: 0.55,  speed: 2.35,  prec: 0.12,  lum: 0.50, outer: false },
      { rFrac: 0.205, count: 4, tiltX: 0.88, tiltZ: -1.02, speed: -2.35, prec: 0.12,  lum: 0.50, outer: false },
      { rFrac: 0.305, count: 5, tiltX: 0.96, tiltZ: -0.45, speed: 1.65,  prec: -0.10, lum: 0.76, outer: false },
      { rFrac: 0.305, count: 5, tiltX: 0.96, tiltZ: 1.12,  speed: -1.65, prec: -0.10, lum: 0.76, outer: false },
      { rFrac: 0.395, count: 2, tiltX: 0.78, tiltZ: 0.28,  speed: 1.15,  prec: 0.16,  lum: 1.0,  outer: true },
    ],
    kr: [
      { rFrac: 0.110, count: 2, tiltX: 1.08, tiltZ: 0.10,             speed: 3.8,   prec: -0.22, lum: 0.30, outer: false },
      { rFrac: 0.190, count: 4, tiltX: 0.92, tiltZ: 0.40,             speed: 2.5,   prec: 0.14,  lum: 0.42, outer: false },
      { rFrac: 0.190, count: 4, tiltX: 0.92, tiltZ: 0.40 + Math.PI / 2, speed: -2.5, prec: 0.14,  lum: 0.42, outer: false },
      { rFrac: 0.295, count: 6, tiltX: 0.96, tiltZ: 0.0,              speed: 1.65,  prec: -0.10, lum: 0.68, outer: false },
      { rFrac: 0.295, count: 6, tiltX: 0.96, tiltZ: Math.PI / 3,      speed: -1.65, prec: -0.10, lum: 0.68, outer: false },
      { rFrac: 0.295, count: 6, tiltX: 0.96, tiltZ: 2 * Math.PI / 3,  speed: 1.65,  prec: -0.10, lum: 0.68, outer: false },
      { rFrac: 0.395, count: 4, tiltX: 0.84, tiltZ: -0.58,            speed: 1.15,  prec: 0.13,  lum: 1.0,  outer: true },
      { rFrac: 0.395, count: 4, tiltX: 0.84, tiltZ: -0.58 + Math.PI / 2, speed: -1.15, prec: 0.13, lum: 1.0, outer: true },
    ],
    xe: [
      { rFrac: 0.095, count: 2, tiltX: 1.06, tiltZ: 0.15,             speed: 4.1,   prec: -0.24, lum: 0.24, outer: false },
      { rFrac: 0.160, count: 4, tiltX: 0.90, tiltZ: 0.35,             speed: 2.8,   prec: 0.15,  lum: 0.32, outer: false },
      { rFrac: 0.160, count: 4, tiltX: 0.90, tiltZ: 0.35 + Math.PI / 2, speed: -2.8, prec: 0.15,  lum: 0.32, outer: false },
      { rFrac: 0.235, count: 6, tiltX: 0.98, tiltZ: 0.20,             speed: 2.0,   prec: -0.12, lum: 0.46, outer: false },
      { rFrac: 0.235, count: 6, tiltX: 0.98, tiltZ: 0.20 + Math.PI / 3, speed: -2.0, prec: -0.12, lum: 0.46, outer: false },
      { rFrac: 0.235, count: 6, tiltX: 0.98, tiltZ: 0.20 + 2 * Math.PI / 3, speed: 2.0, prec: -0.12, lum: 0.46, outer: false },
      { rFrac: 0.320, count: 6, tiltX: 0.92, tiltZ: 0.72,             speed: -1.45, prec: 0.09,  lum: 0.70, outer: false },
      { rFrac: 0.320, count: 6, tiltX: 0.92, tiltZ: 0.72 + Math.PI / 3, speed: 1.45, prec: 0.09,  lum: 0.70, outer: false },
      { rFrac: 0.320, count: 6, tiltX: 0.92, tiltZ: 0.72 + 2 * Math.PI / 3, speed: -1.45, prec: 0.09, lum: 0.70, outer: false },
      { rFrac: 0.405, count: 4, tiltX: 0.82, tiltZ: -0.42,            speed: 1.05,  prec: -0.11, lum: 1.0,  outer: true },
      { rFrac: 0.405, count: 4, tiltX: 0.82, tiltZ: -0.42 + Math.PI / 2, speed: -1.05, prec: -0.11, lum: 1.0, outer: true },
    ],
    'pro-next': [
      { rFrac: 0.37, count: 2, tiltX: 0.94, tiltZ: -0.78, speed: 2.2,  prec: 0.16,  lum: 1.0, outer: true },
      { rFrac: 0.37, count: 2, tiltX: 0.94, tiltZ: 0.78,  speed: -2.2, prec: -0.16, lum: 1.0, outer: true },
    ],
    'flash-next': [
      { rFrac: 0.27, count: 2, tiltX: 1.04, tiltZ: 0.42,  speed: -3.2, prec: -0.22, lum: 0.68, outer: false },
      { rFrac: 0.38, count: 3, tiltX: 0.86, tiltZ: -0.46, speed: 4.4,  prec: 0.28,  lum: 1.0,  outer: true },
    ],
    'flash-lite': [
      { rFrac: 0.27, count: 2, tiltX: 1.02, tiltZ: 0.40,  speed: -3.0, prec: -0.20, lum: 0.68, outer: false },
      { rFrac: 0.38, count: 2, tiltX: 0.86, tiltZ: -0.46, speed: 4.1,  prec: 0.25,  lum: 1.0,  outer: true },
    ],
    '3p': [
      { rFrac: 0.365, count: 3, tiltX: 0.90, tiltZ: -0.52,               speed: 1.75,  prec: 0.14,  lum: 1.0, outer: true },
      { rFrac: 0.365, count: 3, tiltX: 0.90, tiltZ: -0.52 + Math.PI / 2, speed: -1.75, prec: -0.14, lum: 1.0, outer: true },
    ],
  };

  function buildGyroPlanes(shells) {
    const arr = Array.isArray(shells) && shells.length ? shells : [2];
    const m = arr.length;
    const minR = m >= 5 ? 0.095 : (m === 4 ? 0.115 : (m === 3 ? 0.145 : (m === 2 ? 0.175 : 0.35)));
    const maxR = m === 1 ? 0.35 : 0.395;
    const out = [];
    for (let i = 0; i < m; i++) {
      const n = Math.max(1, Number(arr[i]) || 1);
      const frac = m === 1 ? 1 : (i / (m - 1));
      const rFrac = m === 1 ? 0.35 : (minR + frac * (maxR - minR));
      const outer = i === m - 1;
      const lum = outer ? 1.0 : Number((0.30 + 0.48 * Math.pow(frac, 1.35)).toFixed(2));
      const baseSpd = 3.5 - frac * 2.25;
      const prec = (i % 2 === 0 ? -1 : 1) * (0.20 - frac * 0.08);
      const tiltX = outer ? 0.88 : (0.94 + (i % 2) * 0.08);
      const baseZ = (i * 0.62) - 0.38;
      const k = n <= 3 ? 1 : (n <= 10 ? 2 : (n <= 18 ? 3 : 4));
      let rem = n;
      for (let p = 0; p < k; p++) {
        const cnt = Math.ceil(rem / (k - p));
        rem -= cnt;
        if (cnt <= 0) continue;
        out.push({
          rFrac, count: cnt, tiltX, tiltZ: baseZ + (p * Math.PI) / k,
          speed: (p % 2 === 0 ? 1 : -1) * baseSpd, prec, lum, outer,
        });
      }
    }
    return out;
  }

  function hexRgb(hex) {
    const h = String(hex || '#60a5fa').replace('#', '');
    return [parseInt(h.slice(0, 2), 16) || 96, parseInt(h.slice(2, 4), 16) || 165, parseInt(h.slice(4, 6), 16) || 250];
  }
  const rgbA = (rgb, a) => `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${Math.max(0, Math.min(1, a)).toFixed(3)})`;

  const gyroSpecCache = new Map();
  function resolveGyroSpec(elKey) {
    const key = String(elKey || '').toLowerCase();
    if (gyroSpecCache.has(key)) return gyroSpecCache.get(key);
    const plasma = N.fmt?.ELEMENT_PLASMA?.[key] || N.fmt?.ELEMENT_PLASMA?.ti
      || { z: 10, shells: [2, 8], colors: ['#ff5722', '#ff9800', '#fff3c4'] };
    const [c1Hex, c2Hex, coreHex] = plasma.colors;
    const spec = {
      key, z: plasma.z || 10, coreType: plasma.core || 'nucleus',
      c1: hexRgb(c1Hex), c2: hexRgb(c2Hex), core: hexRgb(coreHex), coreHex,
      planes: GYRO_PLANES_PRESET[key] || buildGyroPlanes(plasma.shells),
    };
    gyroSpecCache.set(key, spec);
    return spec;
  }

  function gyroProject(r, theta, tiltX, tiltZ) {
    const x0 = r * Math.cos(theta);
    const y0 = r * Math.sin(theta);
    const y1 = y0 * Math.cos(tiltX);
    const z1 = y0 * Math.sin(tiltX);
    return {
      x: x0 * Math.cos(tiltZ) - y1 * Math.sin(tiltZ),
      y: x0 * Math.sin(tiltZ) + y1 * Math.cos(tiltZ),
      z: z1,
    };
  }

  function gyroRoundRect(ctx, x, y, w, h, r) {
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') {
      ctx.roundRect(x, y, w, h, r);
      return;
    }
    const rr = Math.min(r, w / 2, h / 2);
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  function drawGyroNucleus(ctx, cx, cy, r, c1, core, coreHex) {
    ctx.save();
    const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, r * 3.3);
    halo.addColorStop(0, rgbA(core, 0.94));
    halo.addColorStop(0.36, rgbA(c1, 0.56));
    halo.addColorStop(1, rgbA(c1, 0));
    ctx.fillStyle = halo;
    ctx.beginPath();
    ctx.arc(cx, cy, r * 3.3, 0, Math.PI * 2);
    ctx.fill();

    const body = ctx.createRadialGradient(cx - r * 0.28, cy - r * 0.28, r * 0.1, cx, cy, r);
    body.addColorStop(0, coreHex);
    body.addColorStop(0.55, rgbA(c1, 1));
    body.addColorStop(1, rgbA(c1, 0.85));
    ctx.fillStyle = body;
    ctx.beginPath();
    ctx.arc(cx, cy, r, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
  }

  function drawGyroNova(ctx, cx, cy, s, c1, c2, core, coreHex, t) {
    ctx.save();
    const r = s * (0.21 + 0.012 * Math.sin(t * 2.4));
    const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, r * 2.15);
    halo.addColorStop(0, rgbA(core, 0.94));
    halo.addColorStop(0.35, rgbA(c2, 0.56));
    halo.addColorStop(0.70, rgbA(c1, 0.22));
    halo.addColorStop(1, rgbA(c1, 0));
    ctx.fillStyle = halo;
    ctx.beginPath();
    ctx.arc(cx, cy, r * 2.15, 0, Math.PI * 2);
    ctx.fill();

    const d = r * 0.27 * Math.SQRT1_2;
    ctx.beginPath();
    ctx.moveTo(cx, cy - r);
    ctx.lineTo(cx + d, cy - d);
    ctx.lineTo(cx + r, cy);
    ctx.lineTo(cx + d, cy + d);
    ctx.lineTo(cx, cy + r);
    ctx.lineTo(cx - d, cy + d);
    ctx.lineTo(cx - r, cy);
    ctx.lineTo(cx - d, cy - d);
    ctx.closePath();
    const body = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
    body.addColorStop(0, coreHex);
    body.addColorStop(0.48, rgbA(c2, 0.98));
    body.addColorStop(1, rgbA(c1, 0.92));
    ctx.fillStyle = body;
    ctx.fill();
    ctx.restore();
  }

  function drawGyroBolt(ctx, cx, cy, s, c1, c2, core, coreHex) {
    ctx.save();
    const haloR = s * 0.36;
    const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, haloR);
    halo.addColorStop(0, rgbA(core, 0.90));
    halo.addColorStop(0.42, rgbA(c2, 0.52));
    halo.addColorStop(0.75, rgbA(c1, 0.20));
    halo.addColorStop(1, rgbA(c1, 0));
    ctx.fillStyle = halo;
    ctx.beginPath();
    ctx.arc(cx, cy, haloR, 0, Math.PI * 2);
    ctx.fill();

    const [w, h] = [s * 0.36, s * 0.56];
    const [x0, y0] = [cx - w * 0.5, cy - h * 0.5];
    ctx.beginPath();
    ctx.moveTo(x0 + 0.58 * w, y0);
    ctx.lineTo(x0, y0 + 0.56 * h);
    ctx.lineTo(x0 + 0.45 * w, y0 + 0.56 * h);
    ctx.lineTo(x0 + 0.36 * w, y0 + h);
    ctx.lineTo(x0 + w, y0 + 0.42 * h);
    ctx.lineTo(x0 + 0.54 * w, y0 + 0.42 * h);
    ctx.closePath();
    const grad = ctx.createLinearGradient(cx, y0, cx, y0 + h);
    grad.addColorStop(0, coreHex);
    grad.addColorStop(0.50, rgbA(c2, 0.98));
    grad.addColorStop(1, rgbA(c1, 0.94));
    ctx.fillStyle = grad;
    ctx.fill();
    ctx.lineWidth = Math.max(0.5, s * 0.018);
    ctx.strokeStyle = rgbA(core, 0.82);
    ctx.stroke();
    ctx.restore();
  }

  function drawGyroStarburst(ctx, cx, cy, s, c1, c2, core, coreHex, t) {
    ctx.save();
    const r = s * 0.20;
    const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, r * 2.0);
    halo.addColorStop(0, rgbA(core, 0.88));
    halo.addColorStop(0.38, rgbA(c2, 0.50));
    halo.addColorStop(0.74, rgbA(c1, 0.20));
    halo.addColorStop(1, rgbA(c1, 0));
    ctx.fillStyle = halo;
    ctx.beginPath();
    ctx.arc(cx, cy, r * 2.0, 0, Math.PI * 2);
    ctx.fill();

    const rot = t * 0.32;
    ctx.lineCap = 'round';
    for (let i = 0; i < 3; i++) {
      const a = rot + (i * Math.PI) / 3;
      const dx = Math.cos(a) * r;
      const dy = Math.sin(a) * r;
      ctx.beginPath();
      ctx.moveTo(cx - dx, cy - dy);
      ctx.lineTo(cx + dx, cy + dy);
      ctx.lineWidth = Math.max(1.5, s * 0.072);
      ctx.strokeStyle = rgbA(c1, 0.88);
      ctx.stroke();
      ctx.lineWidth = Math.max(0.85, s * 0.036);
      ctx.strokeStyle = coreHex;
      ctx.stroke();
    }
    ctx.fillStyle = coreHex;
    ctx.beginPath();
    ctx.arc(cx, cy, Math.max(1.3, s * 0.056), 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
  }

  function drawGyroElectron(ctx, x, y, r, col, core, coreHex, alpha, glowMul) {
    ctx.save();
    ctx.globalAlpha = Math.max(0.05, Math.min(1, alpha));
    const g = ctx.createRadialGradient(x, y, 0, x, y, r * glowMul);
    g.addColorStop(0, rgbA(core, 0.96));
    g.addColorStop(0.38, rgbA(col, 0.72));
    g.addColorStop(1, rgbA(col, 0));
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(x, y, r * glowMul, 0, Math.PI * 2);
    ctx.fill();
    ctx.fillStyle = coreHex;
    ctx.beginPath();
    ctx.arc(x, y, r, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
  }

  function getPlasmaBrightnessFactor() {
    const raw = N.ui?.getPlasmaBrightness?.();
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) return 1;
    return Math.max(0.2, Math.min(2.0, n / 100));
  }

  function liftPlasmaRgb(rgb, b) {
    if (b <= 1) return rgb;
    const lift = (b - 1) * 0.36;
    return [
      Math.min(255, Math.round(rgb[0] + (255 - rgb[0]) * lift)),
      Math.min(255, Math.round(rgb[1] + (255 - rgb[1]) * lift)),
      Math.min(255, Math.round(rgb[2] + (255 - rgb[2]) * lift)),
    ];
  }

  function drawGyroElement(ctx, s, spec, t, isLight, brightArg) {
    const b = Math.max(0.2, Math.min(2.0, Number(brightArg) > 0 ? Number(brightArg) : getPlasmaBrightnessFactor()));
    const hi = Math.max(0, b - 1);
    const c1 = liftPlasmaRgb(spec.c1, b);
    const c2 = liftPlasmaRgb(spec.c2, b);
    const { core, coreHex } = spec;
    const haloBoost = b <= 1 ? (0.72 + 0.28 * b) : (1 + hi * 0.32);
    const [cx, cy, pad, rad] = [s / 2, s / 2, s * 0.035, s * 0.20];

    ctx.save();
    gyroRoundRect(ctx, pad, pad, s - pad * 2, s - pad * 2, rad);
    ctx.fillStyle = isLight ? '#0f131d' : '#090c14';
    ctx.fill();
    const bgGrad = ctx.createRadialGradient(cx, cy, s * 0.04, cx, cy, s * 0.54);
    bgGrad.addColorStop(0, rgbA(c1, 0.17 * b));
    bgGrad.addColorStop(0.68, rgbA(c2, 0.05 * b));
    bgGrad.addColorStop(1, rgbA(c1, 0));
    ctx.fillStyle = bgGrad;
    ctx.fill();
    ctx.lineWidth = Math.max(1.15, s * 0.025) * (1 + hi * 0.14);
    ctx.strokeStyle = rgbA(c1, 0.68 * b);
    ctx.stroke();
    ctx.restore();

    const isSmall = s <= 36;
    const isDense = spec.z >= 36;
    const backRings = [];
    const frontRings = [];
    const particles = [];
    const trails = [];

    for (let pi = 0; pi < spec.planes.length; pi++) {
      const pl = spec.planes[pi];
      const r = s * pl.rFrac;
      const tz = pl.tiltZ + t * pl.prec;
      const col = pl.outer ? c1 : c2;

      if (!isSmall || pl.lum >= 0.45) {
        const ringSteps = isSmall ? 28 : 64;
        const pts = [];
        for (let k = 0; k <= ringSteps; k++) {
          pts.push(gyroProject(r, (2 * Math.PI * k) / ringSteps, pl.tiltX, tz));
        }
        const lw = Math.max(0.55, s * (pl.outer ? 0.012 : (isDense ? 0.006 : 0.008)));
        for (let k = 0; k < ringSteps; k++) {
          const a = pts[k];
          const b = pts[k + 1];
          const seg = { x1: cx + a.x, y1: cy + a.y, x2: cx + b.x, y2: cy + b.y, col, lw, lum: pl.lum, outer: pl.outer };
          if ((a.z + b.z) * 0.5 < 0) backRings.push(seg); else frontRings.push(seg);
        }
      }

      const outerDotFrac = pl.count <= 2 ? 0.036 : 0.026;
      const innerDotFrac = spec.z >= 50 ? 0.0125 : (spec.z >= 30 ? 0.0145 : (spec.z > 15 ? 0.017 : 0.022));
      const baseDot = Math.max(isSmall ? 0.85 : 1.15, s * (pl.outer ? outerDotFrac : innerDotFrac));
      const trailSpan = Math.min(0.56, (Math.PI * 0.82) / Math.max(pl.count, 1.5));
      const trailSteps = isSmall ? 3 : (isDense && !pl.outer ? 4 : 7);
      const enableTrail = !isSmall || pl.lum >= 0.65;

      for (let e = 0; e < pl.count; e++) {
        const theta = (2 * Math.PI * e) / pl.count + t * pl.speed + pi * 1.17;
        const pt = gyroProject(r, theta, pl.tiltX, tz);
        particles.push({ x: cx + pt.x, y: cy + pt.y, z: pt.z, maxR: r, baseDot, col, lum: pl.lum });

        if (enableTrail) {
          const dir = pl.speed >= 0 ? 1 : -1;
          for (let ts = 0; ts < trailSteps; ts++) {
            const f0 = ts / trailSteps;
            const f1 = (ts + 1) / trailSteps;
            const p0 = gyroProject(r, theta - dir * trailSpan * f0, pl.tiltX, tz);
            const p1 = gyroProject(r, theta - dir * trailSpan * f1, pl.tiltX, tz);
            trails.push({
              x1: cx + p0.x, y1: cy + p0.y, x2: cx + p1.x, y2: cy + p1.y,
              z: (p0.z + p1.z) * 0.5, maxR: r, f: f0, col, lum: pl.lum,
              lw: baseDot * (1.35 - f0 * 0.98),
            });
          }
        }
      }
    }

    ctx.save();
    ctx.lineCap = 'round';
    for (const seg of backRings) {
      ctx.beginPath();
      ctx.moveTo(seg.x1, seg.y1);
      ctx.lineTo(seg.x2, seg.y2);
      ctx.strokeStyle = rgbA(seg.col, (seg.outer ? 0.16 : 0.07) * seg.lum * b);
      ctx.lineWidth = seg.lw * 0.85;
      ctx.stroke();
    }
    for (const tr of trails) {
      if (tr.z >= 0) continue;
      const depth = (tr.z / Math.max(1, tr.maxR) + 1) * 0.5;
      ctx.beginPath();
      ctx.moveTo(tr.x1, tr.y1);
      ctx.lineTo(tr.x2, tr.y2);
      ctx.strokeStyle = rgbA(tr.col, (1 - tr.f) * 0.36 * tr.lum * (0.4 + depth * 0.6) * b);
      ctx.lineWidth = Math.max(0.55, tr.lw * (0.6 + depth * 0.4));
      ctx.stroke();
    }
    ctx.restore();

    const pAlphaMul = Math.min(1.45, b);
    particles.sort((a, bPt) => a.z - bPt.z);
    for (const pt of particles) {
      if (pt.z >= 0) break;
      const depth = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5;
      drawGyroElectron(ctx, pt.x, pt.y, pt.baseDot * (0.64 + depth * 0.52), pt.col, core, coreHex, pt.lum * (0.24 + depth * 0.52) * pAlphaMul, 2.0 * haloBoost);
    }

    ctx.save();
    if (b < 1) ctx.globalAlpha = 0.28 + 0.72 * b;
    if (hi > 0.01) {
      ctx.save();
      ctx.globalCompositeOperation = 'lighter';
      const bloomR = s * (0.34 + hi * 0.12);
      const bloom = ctx.createRadialGradient(cx, cy, 0, cx, cy, bloomR);
      bloom.addColorStop(0, rgbA(core, hi * 0.44));
      bloom.addColorStop(0.45, rgbA(c1, hi * 0.32));
      bloom.addColorStop(1, rgbA(c1, 0));
      ctx.fillStyle = bloom;
      ctx.beginPath();
      ctx.arc(cx, cy, bloomR, 0, Math.PI * 2);
      ctx.fill();
      ctx.restore();
    }
    if (spec.coreType === 'nova') drawGyroNova(ctx, cx, cy, s, c1, c2, core, coreHex, t);
    else if (spec.coreType === 'bolt') drawGyroBolt(ctx, cx, cy, s, c1, c2, core, coreHex);
    else if (spec.coreType === 'starburst') drawGyroStarburst(ctx, cx, cy, s, c1, c2, core, coreHex, t);
    else drawGyroNucleus(ctx, cx, cy, Math.max(2.2, s * (spec.z >= 36 ? 0.072 : 0.070)), c1, core, coreHex);
    ctx.restore();

    ctx.save();
    ctx.lineCap = 'round';
    for (const seg of frontRings) {
      ctx.beginPath();
      ctx.moveTo(seg.x1, seg.y1);
      ctx.lineTo(seg.x2, seg.y2);
      ctx.strokeStyle = rgbA(seg.col, (seg.outer ? 0.34 : 0.15) * seg.lum * b);
      ctx.lineWidth = seg.lw * 1.1;
      ctx.stroke();
    }
    for (const tr of trails) {
      if (tr.z < 0) continue;
      const depth = (tr.z / Math.max(1, tr.maxR) + 1) * 0.5;
      ctx.beginPath();
      ctx.moveTo(tr.x1, tr.y1);
      ctx.lineTo(tr.x2, tr.y2);
      ctx.strokeStyle = rgbA(tr.col, (1 - tr.f) * 0.64 * tr.lum * (0.5 + depth * 0.5) * b);
      ctx.lineWidth = Math.max(0.65, tr.lw * (0.75 + depth * 0.45));
      ctx.stroke();
    }
    ctx.restore();

    for (const pt of particles) {
      if (pt.z < 0) continue;
      const depth = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5;
      drawGyroElectron(ctx, pt.x, pt.y, pt.baseDot * (0.70 + depth * 0.56), pt.col, core, coreHex, pt.lum * (0.52 + depth * 0.48) * pAlphaMul, (2.35 + depth * 0.85) * haloBoost);
    }
  }

  const HAS_CANVAS = (() => {
    try {
      const c = typeof document !== 'undefined' && typeof document.createElement === 'function' ? document.createElement('canvas') : null;
      return Boolean(c && typeof c.getContext === 'function' && c.getContext('2d'));
    } catch (_) { return false; }
  })();
  const isLightMode = () => Boolean(
    document.documentElement?.getAttribute?.('data-theme') === 'light'
    || document.documentElement?.classList?.contains?.('light')
    || (typeof root.matchMedia === 'function' && !document.documentElement?.getAttribute?.('data-theme')
      && root.matchMedia('(prefers-color-scheme: light)').matches)
  );
  const prefersReducedMotion = () => Boolean(
    typeof root.matchMedia === 'function' && root.matchMedia('(prefers-reduced-motion: reduce)').matches
  );

  const GYRO_SESSION_SALT = Math.floor(Math.random() * 0x7fffffff);
  const gyroItems = new Map();
  let gyroRaf = 0;
  let gyroSimTime = 1.4;
  let gyroLastTs = 0;
  let gyroInTick = false;

  function gyroHash32(str, salt) {
    let h = (2166136261 ^ salt) >>> 0;
    for (let i = 0; i < str.length; i++) {
      h ^= str.charCodeAt(i);
      h = Math.imul(h, 16777619) >>> 0;
    }
    h ^= h >>> 16;
    h = Math.imul(h, 0x85ebca6b) >>> 0;
    h ^= h >>> 13;
    h = Math.imul(h, 0xc2b2ae35) >>> 0;
    return (h ^ (h >>> 16)) >>> 0;
  }

  function resolveGyroVariance(cv, seedHint) {
    if (cv && cv._gyroVar) return cv._gyroVar;
    const rawSeed = String(
      seedHint
      || cv?.getAttribute?.('data-gyro-seed')
      || cv?.closest?.('[data-key]')?.getAttribute?.('data-key')
      || cv?.closest?.('[data-member]')?.getAttribute?.('data-member')
      || ''
    ).trim();
    let v;
    if (rawSeed) {
      const h1 = gyroHash32(rawSeed, GYRO_SESSION_SALT);
      const h2 = gyroHash32(`${rawSeed}#spd`, GYRO_SESSION_SALT ^ 0x5bd1e995);
      v = {
        tOffset: (h1 / 0x100000000) * 90,
        speedMul: 0.84 + (h2 / 0x100000000) * 0.34,
      };
    } else {
      v = {
        tOffset: Math.random() * 90,
        speedMul: 0.84 + Math.random() * 0.34,
      };
    }
    if (cv) cv._gyroVar = v;
    return v;
  }

  function gyroPrune() {
    const now = Date.now();
    for (const [cv, item] of gyroItems.entries()) {
      if (cv.isConnected) {
        item.seenConnected = true;
      } else if (item.seenConnected || (now - item.createdAt > 1500)) {
        gyroItems.delete(cv);
      }
    }
    if (!gyroItems.size && gyroRaf && typeof root.cancelAnimationFrame === 'function') {
      root.cancelAnimationFrame(gyroRaf);
      gyroRaf = 0;
    }
  }

  function gyroSchedule() {
    if (!HAS_CANVAS || gyroRaf || !gyroItems.size || prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') return;
    if (document.hidden) return;
    gyroLastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
    gyroRaf = root.requestAnimationFrame(gyroTick);
  }

  function gyroTick(now) {
    gyroRaf = 0;
    if (gyroInTick || !HAS_CANVAS) return;
    gyroInTick = true;
    try {
      const ts = typeof now === 'number' ? now : (typeof performance !== 'undefined' ? performance.now() : Date.now());
      if (gyroLastTs) gyroSimTime += Math.min(0.05, Math.max(0, (ts - gyroLastTs) / 1000));
      gyroLastTs = ts;
      const light = isLightMode();
      const bright = getPlasmaBrightnessFactor();
      const wall = Date.now();
      for (const [cv, item] of gyroItems.entries()) {
        if (cv.isConnected) item.seenConnected = true;
        else if (item.seenConnected || (wall - item.createdAt > 1500)) {
          gyroItems.delete(cv);
          continue;
        } else continue;
        if (typeof cv.closest === 'function' && cv.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden')) continue;
        item.ctx.clearRect(0, 0, item.size, item.size);
        drawGyroElement(item.ctx, item.size, item.spec, gyroSimTime * item.speedMul + item.tOffset, light, bright);
      }
    } finally {
      gyroInTick = false;
    }
    if (gyroItems.size && !document.hidden && !prefersReducedMotion()) {
      gyroRaf = root.requestAnimationFrame(gyroTick);
    }
  }

  function registerGyroCanvas(cv, elKey, size, seedHint) {
    if (!HAS_CANVAS || !cv || typeof cv.getContext !== 'function') return;
    const s = Math.max(16, Number(size) || Number(cv.getAttribute?.('data-gyro-size')) || 24);
    const dpr = Math.min(Math.max(root.devicePixelRatio || 1, 2), 2.5);
    const px = Math.round(s * dpr);
    if (cv.width !== px) cv.width = px;
    if (cv.height !== px) cv.height = px;
    const ctx = cv.getContext('2d');
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const spec = resolveGyroSpec(elKey);
    const prev = gyroItems.get(cv);
    const variance = prev ? { tOffset: prev.tOffset, speedMul: prev.speedMul } : resolveGyroVariance(cv, seedHint);
    const item = {
      cv, ctx, size: s, spec,
      tOffset: variance.tOffset,
      speedMul: variance.speedMul,
      seenConnected: Boolean(cv.isConnected),
      createdAt: Date.now(),
    };
    gyroItems.set(cv, item);
    ctx.clearRect(0, 0, s, s);
    drawGyroElement(ctx, s, spec, gyroSimTime * item.speedMul + item.tOffset, isLightMode());
    gyroSchedule();
  }

  function scanGyroCanvases(scope) {
    if (!HAS_CANVAS) return;
    const rootEl = scope || document;
    if (rootEl && typeof rootEl.querySelectorAll === 'function') {
      rootEl.querySelectorAll('canvas.gyro-atom-canvas[data-gyro-el]').forEach((cv) => {
        const elKey = cv.getAttribute('data-gyro-el');
        const size = Number(cv.getAttribute('data-gyro-size')) || 24;
        const ex = gyroItems.get(cv);
        if (!ex || ex.spec.key !== String(elKey || '').toLowerCase() || ex.size !== size) {
          registerGyroCanvas(cv, elKey, size);
        }
      });
    }
    gyroPrune();
    gyroSchedule();
  }

  if (HAS_CANVAS && typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) {
        if (gyroRaf && typeof root.cancelAnimationFrame === 'function') {
          root.cancelAnimationFrame(gyroRaf);
          gyroRaf = 0;
        }
      } else {
        gyroLastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
        gyroSchedule();
      }
    });
  }
  function redrawAllGyroCanvases() {
    if (!HAS_CANVAS || !gyroItems.size) return;
    const light = isLightMode();
    const bright = getPlasmaBrightnessFactor();
    for (const [cv, item] of gyroItems.entries()) {
      if (!cv.isConnected) continue;
      item.ctx.clearRect(0, 0, item.size, item.size);
      drawGyroElement(item.ctx, item.size, item.spec, gyroSimTime * item.speedMul + item.tOffset, light, bright);
    }
  }

  N.gyro = { registerCanvas: registerGyroCanvas, scan: scanGyroCanvases, prune: gyroPrune, redrawAll: redrawAllGyroCanvases, drawElement: drawGyroElement };
  function populateModelBadge(host, badge, opts = {}) {
    if (!host) return { w: 0, h: 0 };
    clearEl(host);
    host.classList?.remove('is-gyro');
    if (!badge || (!badge.fullLabel && !badge.text)) {
      host.removeAttribute('data-model-tone');
      showEl(host, false);
      return { w: 0, h: 0 };
    }
    const isDock = opts.variant === 'dock';
    const pfx = isDock ? 'dock-task-model-' : 'node-model-';
    const maxH = opts.maxHeight > 0 ? opts.maxHeight : 0;
    const useVec = Boolean(isDock || (maxH && maxH < 24));
    host.setAttribute('data-model-tone', badge.tone || '3p');
    showEl(host, true);
    addTip(host, badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || ''));
    const elems = [];
    const add = (t, attrs, txt) => elems.push(svgEl(t, attrs, txt));
    const orbit = (r, sw, opacity) => add('circle', { class: `${pfx}orbit`, ...BADGE_ORBIT_BASE, r, 'stroke-width': sw, opacity });
    const dot = (cx, cy, r) => add('circle', { class: `${pfx}glyph`, cx, cy, r });
    const ell = (rx, ry, rot) => add('ellipse', {
      class: `${pfx}orbit`, ...BADGE_ORBIT_BASE, rx, ry, opacity: 0.72, transform: `rotate(${rot} 12 12)`,
    });
    const drawSym = (txt, x, y) => {
      if (!useVec) return add('text', { class: `${pfx}symbol`, x, y, 'text-anchor': 'middle' }, txt);
      vectorSymbolPaths(txt, x, y).forEach((it) => add('path', {
        class: `${pfx}orbit`, d: it.d, transform: `translate(${it.x.toFixed(2)},${it.y.toFixed(2)})`,
        fill: 'none', 'stroke-width': 1.65, 'stroke-linecap': 'round', 'stroke-linejoin': 'round', style: VEC_STYLE,
      }));
    };
    let [rawW, rawH] = [24, 24];
    const isPhys = badge.pack === 'physics';
    const kind = (opts.pillMode || badge.kind === 'pill') ? 'pill' : badge.kind;
    if (kind === 'pill') {
      const txt = badge.text || N.fmt?.compactModelTag?.(badge.fullLabel, N.state?.models) || 'model';
      rawW = Math.max(isDock ? 30 : 32, Math.min(isDock ? 58 : 62, Math.round(txt.length * 7.2 + (isDock ? 10 : 12))));
      rawH = isDock ? 17 : 18;
      add('rect', { class: `${pfx}bg`, width: rawW, height: rawH, rx: isDock ? 4 : 5 });
      add('text', { class: `${pfx}text`, x: rawW / 2, y: isDock ? 12.5 : 13, 'text-anchor': 'middle' }, txt);
    } else if (isPhys && HAS_CANVAS && typeof document.createElement === 'function') {
      const wantSize = opts.size > 0 ? opts.size : 24;
      const foSize = (maxH && maxH < wantSize) ? maxH : wantSize;
      const gyroKey = (badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : (badge.key || 'ti');
      [rawW, rawH] = [foSize, foSize];
      host.classList?.add('is-gyro');
      const fo = svgEl('foreignObject', { class: 'gyro-fo', x: 0, y: 0, width: foSize, height: foSize });
      const cv = document.createElement('canvas');
      cv.className = 'gyro-atom-canvas';
      cv.setAttribute('data-gyro-el', gyroKey);
      cv.setAttribute('data-gyro-size', String(foSize));
      const seed = opts.seed || badge.seed || host.closest?.('[data-key]')?.getAttribute?.('data-key') || '';
      if (seed) cv.setAttribute('data-gyro-seed', seed);
      cv.style.width = `${foSize}px`;
      cv.style.height = `${foSize}px`;
      fo.appendChild(cv);
      elems.push(fo);
      registerGyroCanvas(cv, gyroKey, foSize, seed);
    } else if (kind === 'pro-next') {
      add('polygon', { class: `${pfx}bg`, points: OCT_PTS });
      if (isPhys) [-35, 35].forEach((a) => ell(8.4, 3.6, a));
      else add('polygon', { class: `${pfx}sheen`, points: OCT_SHEEN, 'stroke-width': 0.75, opacity: 0.42 });
      add('path', { class: `${pfx}glyph`, d: novaPath(12, 12, isPhys ? 4.4 : 6.0, 0.27) });
    } else if (kind === 'flash-next') {
      [rawW, rawH] = [isPhys ? 28 : 29, 22];
      const polyPts = isPhys ? '5.5,1.1 26.9,1.1 22.5,20.9 1.1,20.9' : '5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9';
      add('polygon', { class: `${pfx}bg`, points: polyPts });
      if (isPhys) {
        add('circle', { class: `${pfx}orbit`, cx: 14, cy: 11, r: 7.2, 'stroke-width': 0.85, 'stroke-dasharray': '2.4 2', opacity: 0.68 });
        add('path', { class: `${pfx}glyph`, d: boltPath(9.6, 4.0, 9.0, 14.0) });
      } else {
        [[5.0, 8.0, 9.4, 0.62], [3.8, 12.5, 8.4, 0.45]].forEach(([x1, y, x2, op]) => add('line', {
          class: `${pfx}orbit`, x1, y1: y, x2, y2: y, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: op,
        }));
        add('path', { class: `${pfx}glyph`, d: boltPath(10.6, 3.6, 10.2, 14.8) });
      }
    } else if (kind === '3p') {
      if (isPhys) {
        add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
        [-30, 60].forEach((a) => ell(8.8, 3.6, a));
        add('path', {
          class: `${pfx}orbit`, d: 'M12,7.6 V16.4 M8.2,9.8 L15.8,14.2 M15.8,9.8 L8.2,14.2',
          'stroke-width': 1.5, 'stroke-linecap': 'round', style: VEC_STYLE,
        });
      } else {
        rawW = 26;
        add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
        add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
        add('path', {
          class: `${pfx}orbit`, d: 'M5.4,3.3 V7.5 M3.58,4.35 L7.22,6.45 M7.22,4.35 L3.58,6.45',
          'stroke-width': 0.95, 'stroke-linecap': 'round', opacity: 0.85,
        });
        drawSym(badge.symbol || '3P', 13.6, 17.8);
      }
    } else if (isPhys) {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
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
        [4.1, 6.5, 9.0].forEach((r, i) => orbit(r, 0.85, 0.6 + i * 0.1));
        dot(12, 12, 1.8);
      }
    } else {
      rawW = 26;
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
      add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      const numPath = bitmapNumPath(badge.atomicNum, 3.3, 3.1, 0.8);
      if (numPath) add('path', { class: `${pfx}num`, d: numPath });
      drawSym(badge.symbol || 'E', 13.6, 17.8);
    }
    if (maxH && rawH > maxH) {
      const scale = maxH / rawH;
      const art = addSvg(host, 'g', { transform: `scale(${scale.toFixed(4)})` });
      elems.forEach((el) => art.appendChild(el));
      return { w: Number((rawW * scale).toFixed(2)), h: maxH, rawW, rawH, scale };
    }
    if (!host.classList?.contains('is-gyro') && kind !== 'pill' && opts.size > 28 && rawH > 0) {
      const scale = opts.size / 28;
      const art = addSvg(host, 'g', { transform: `scale(${scale.toFixed(4)})` });
      elems.forEach((el) => art.appendChild(el));
      return { w: Number((rawW * scale).toFixed(2)), h: Number((rawH * scale).toFixed(2)), rawW, rawH, scale };
    }
    elems.forEach((el) => host.appendChild(el));
    return { w: rawW, h: rawH, rawW, rawH, scale: 1 };
  }

  function hexPoints(w, h, inset = 0) {
    const [c, x1, y1, ym] = [11, w - inset, h - inset, h / 2];
    return `${inset + c},${inset} ${x1 - c},${inset} ${x1},${ym} ${x1 - c},${y1} ${inset + c},${y1} ${inset},${ym}`;
  }
  function populateWitnessPips(host, pips, rightX, cy) {
    clearEl(host);
    const list = Array.isArray(pips) ? pips : [];
    if (!list.length) {
      host.style.display = 'none';
      return 0;
    }
    const pitch = 11;
    setAttrs(host, { transform: `translate(${rightX - (list.length - 1) * pitch - 3.5},${cy})` });
    host.style.display = '';
    list.forEach((p, idx) => addTip(
      addSvg(host, 'circle', { class: 'node-wit-pip', cx: idx * pitch, cy: 0, r: 3.5, 'data-verdict': p?.state || 'pending' }),
      `@${p?.name || 'witness'}: ${p?.state || 'pending'}`
    ));
    return list.length * pitch + 4;
  }
  function populateMetaLine(el, dur, gen, isRetry, genClass) {
    clearEl(el);
    if (dur && gen) el.appendChild(document.createTextNode(`${dur} · `));
    else if (dur) {
      el.textContent = dur;
      return;
    }
    if (gen) addSvg(el, 'tspan', { class: `${genClass}${isRetry ? ' is-retry' : ''}` }, gen);
  }

  const NODE_STATUS_COLORS = Object.freeze({
    running: '#4f8cff',
    waiting: '#38bdf8',
    ok: '#22c55e',
    blocked: '#f59e0b',
    failed: '#ef4444',
    waiting_hold: '#f59e0b',
    pending: '#64748b',
    superseded: '#4b8a8e',
    skipped: '#64748b',
    cancelled: '#64748b',
    bypassed: '#64748b',
  });
  const NODE_TONE_HEX = Object.freeze({
    h: '#f43f5e', he: '#fbbf24', li: '#e11d48', b: '#22c55e', c: '#2dd4bf',
    ne: '#ff5722', si: '#93c5fd', ar: '#a855f7', ti: '#60a5fa', ga: '#8b5cf6',
    kr: '#34d399', xe: '#818cf8', el: '#06b6d4', pro: '#f59e0b', flash: '#fb923c',
    lite: '#14b8a6', '3p': '#e07a5f',
  });
  function resolveNodeElementHex(badge, fallbackHex) {
    if (!badge) return fallbackHex;
    const key = (badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : String(badge.key || '').toLowerCase();
    const plasmaHex = key && N.fmt?.ELEMENT_PLASMA?.[key]?.colors?.[0];
    if (plasmaHex) return plasmaHex;
    const toneHex = badge.tone && NODE_TONE_HEX[String(badge.tone).toLowerCase()];
    return toneHex || fallbackHex;
  }
  function computeWitnessSummary(pips, effectiveBucket, rawStatus) {
    const list = Array.isArray(pips) ? pips : [];
    const tot = list.length;
    let ok = 0;
    let dissent = 0;
    for (const p of list) {
      if (p?.state === 'approve') ok += 1;
      else if (p?.state === 'dissent') dissent += 1;
    }
    const inReview = Boolean(
      tot > 0 && dissent === 0 && effectiveBucket !== 'ok' && effectiveBucket !== 'pending'
      && (ok > 0 || effectiveBucket === 'waiting' || rawStatus === 'reported' || rawStatus === 'reviewed')
    );
    return { tot, ok, dissent, inReview };
  }
  function nodeCrownSegments(node, effectiveBucket, wit) {
    if (isGhostBucket(effectiveBucket) || effectiveBucket === 'pending') return ['pending'];
    if (effectiveBucket === 'waiting_hold') return ['blocked'];
    if (effectiveBucket === 'running' && !wit.inReview && wit.dissent === 0) return ['running'];
    if (wit.tot > 0 && (effectiveBucket === 'ok' || wit.inReview || wit.dissent > 0 || effectiveBucket === 'blocked' || effectiveBucket === 'failed')) {
      const segs = [];
      for (let i = 0; i < wit.tot; i += 1) {
        if (i < wit.ok) segs.push('ok');
        else if (i < wit.ok + wit.dissent) segs.push('failed');
        else if (wit.inReview) segs.push('running');
        else segs.push('blocked');
      }
      return segs;
    }
    return [effectiveBucket === 'waiting' ? 'running' : effectiveBucket];
  }
  function renderNodeCrownBar(crownHost, segs, boxW, elHex, skin, idSeed) {
    clearEl(crownHost);
    const isEq = skin === 'equalizer';
    const isBreakout = skin === 'breakout';
    const isStudio = skin === 'studio';
    const isPulse = skin === 'pulse';
    const isHatch = skin === 'hatch';
    const isCharge = skin === 'charge';
    const crownH = isEq ? 9 : 6;
    crownHost.setAttribute('data-skin', skin);
    addSvg(crownHost, 'rect', { class: 'node-crown-rail', x: 0, y: 0, width: boxW, height: crownH });
    addSvg(crownHost, 'line', { class: 'node-crown-border', x1: 0, y1: crownH, x2: boxW, y2: crownH });

    let defsEl = null;
    const ensureDefs = () => (defsEl ||= addSvg(crownHost, 'defs', {}));
    const hasRun = segs.includes('running');
    const hasOk = segs.includes('ok');
    let runGradId = '';
    let okGradId = '';
    let hatchPatId = '';
    let chargeGradId = '';
    if (isBreakout && hasRun) {
      runGradId = `${idSeed}-crun`;
      const g = addSvg(ensureDefs(), 'linearGradient', { id: runGradId, x1: '0%', y1: '0%', x2: '100%', y2: '0%' });
      addSvg(g, 'stop', { offset: '0%', 'stop-color': '#3b82f6' });
      addSvg(g, 'stop', { offset: '62%', 'stop-color': '#4f8cff' });
      addSvg(g, 'stop', { offset: '100%', 'stop-color': elHex || '#4f8cff' });
    }
    if (hasOk && !isEq) {
      okGradId = `${idSeed}-cok`;
      const g = addSvg(ensureDefs(), 'linearGradient', { id: okGradId, x1: '0%', y1: '0%', x2: '100%', y2: '0%' });
      addSvg(g, 'stop', { offset: '0%', 'stop-color': '#22c55e' });
      addSvg(g, 'stop', { offset: '100%', 'stop-color': elHex || '#22c55e' });
    }
    if ((isHatch || isStudio) && hasRun) {
      hatchPatId = `${idSeed}-chat`;
      const pat = addSvg(ensureDefs(), 'pattern', {
        id: hatchPatId, class: 'node-crown-hatch-pat', width: 8, height: 8,
        patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)',
      });
      addSvg(pat, 'rect', { width: 8, height: 8, fill: isStudio ? '#1d4ed8' : '#2563eb' });
      addSvg(pat, 'rect', { width: 4, height: 8, fill: isStudio ? '#3b82f6' : '#60a5fa' });
    }
    if (isCharge && hasRun) {
      chargeGradId = `${idSeed}-cchg`;
      const g = addSvg(ensureDefs(), 'linearGradient', { id: chargeGradId, x1: '0%', y1: '0%', x2: '100%', y2: '0%' });
      addSvg(g, 'stop', { offset: '0%', 'stop-color': '#4f8cff' });
      addSvg(g, 'stop', { offset: '100%', 'stop-color': '#38bdf8' });
    }

    const padX = 2;
    const gap = segs.length > 1 ? 3 : 0;
    const innerW = Math.max(20, boxW - padX * 2);
    const segW = Math.max(6, (innerW - gap * (segs.length - 1)) / segs.length);
    segs.forEach((b, idx) => {
      const sx = Number((padX + idx * (segW + gap)).toFixed(2));
      const sw = Number(segW.toFixed(2));
      if (isEq) {
        const sg = addSvg(crownHost, 'g', { class: `node-crown-seg is-${b}`, 'data-bucket': b });
        for (let tier = 0; tier < 3; tier += 1) {
          addSvg(sg, 'rect', {
            class: 'node-crown-eq-tier', 'data-tier': tier,
            x: sx, y: 1.5 + tier * 2.4, width: sw, height: 1.6, rx: 0.7,
          });
        }
        return;
      }
      const attrs = {
        class: `node-crown-seg is-${b}`, 'data-bucket': b,
        x: sx, y: 1, width: sw, height: 4, rx: 1.8,
      };
      if (b === 'running') {
        if (isBreakout && runGradId) attrs.fill = `url(#${runGradId})`;
        else if ((isHatch || isStudio) && hatchPatId) attrs.fill = `url(#${hatchPatId})`;
      } else if (b === 'ok' && okGradId) {
        attrs.fill = `url(#${okGradId})`;
      }
      addSvg(crownHost, 'rect', attrs);
      if (b === 'running') {
        if (isBreakout || isStudio) {
          const spW = isStudio ? 6 : 8;
          const travel = Math.max(4, Number((sw - spW - 4).toFixed(2)));
          addSvg(crownHost, 'rect', {
            class: 'node-crown-spark', x: Number((sx + 2).toFixed(2)), y: 1, width: spW, height: 4, rx: 2,
            style: `--dock-ball-dx:${travel}px;animation-delay:${((idx % 3) * 0.25).toFixed(2)}s`,
          });
        } else if (isPulse) {
          const travel = Math.max(4, Number((sw - 8).toFixed(2)));
          addSvg(crownHost, 'circle', {
            class: 'node-crown-orb', cx: Number((sx + 4).toFixed(2)), cy: 3, r: 2.3,
            style: `--dock-ball-dx:${travel}px;animation-delay:${((idx % 3) * 0.25).toFixed(2)}s`,
          });
        } else if (isCharge && sw > 8) {
          addSvg(crownHost, 'rect', {
            class: 'node-crown-charge', x: Number((sx + 0.8).toFixed(2)), y: 1.3,
            width: Number(Math.max(4, (sw - 1.6) * 0.68).toFixed(2)), height: 3.4, rx: 1.4,
            fill: chargeGradId ? `url(#${chargeGradId})` : '#60a5fa',
          });
        }
      }
    });
    return crownH;
  }
  function denseCardMetrics(box) {
    const h = box?.h || 84;
    const hT = clampNum(0, (h - 84) / 18, 1);
    const wideInfo = Boolean(box?.wideInfo);
    const padX = Math.round(lerpNum(14, 16, hT));
    const titleFont = Number(lerpNum(13.5, 14.5, hT).toFixed(2));
    const metaFont = Number(lerpNum(12, 12.5, hT).toFixed(2));
    const iconSize = Math.round(lerpNum(28, 32, hT));
    const titleY = Math.round(lerpNum(28, 32, hT));
    const subY = Math.round(lerpNum(47, 55, hT));
    const row2PillY = Math.round(lerpNum(33, 41, hT));
    const footerLineY = Math.round(lerpNum(56, 68, hT));
    const footerY = Math.round(lerpNum(72, 88, hT));
    const pillH = metaFont >= 12.3 ? 19 : 18;
    const pillTextY = metaFont >= 12.3 ? 13.5 : 13;
    const retryPillY = footerY - 13;
    const iconTopY = Math.round(lerpNum(14, 17, hT));
    const iconTopYSmall = Math.round(lerpNum(17, 20, hT));
    const hopXOff = Math.round((iconSize + 24) / 2) + 10;
    const hopTopY = iconTopY + Math.round((iconSize - 24) / 2);
    const subBadgeY = Math.round(lerpNum(15, 18, hT));
    return {
      hT, wideInfo, padX, titleFont, metaFont, iconSize,
      titleY, subY, row2PillY, footerLineY, footerY, pillH, pillTextY,
      retryPillY, iconTopY, iconTopYSmall, hopXOff, hopTopY, subBadgeY,
    };
  }
  function cleanFullHostLabel(hostFull, hostTag) {
    const raw = String(hostFull || '').trim();
    if (!raw) return String(hostTag || '').trim();
    if (/^[a-z0-9]{48,}$/i.test(raw)) return `${raw.slice(0, 8)}…${raw.slice(-4)}`;
    const hostPart = raw.replace(/:\d+$/, '');
    const isIP = /^\d+(?:\.\d+){3}$/.test(hostPart) || hostPart.includes(':');
    const clean = (!isIP && hostPart.includes('.')) ? (hostPart.split('.')[0] || raw).trim() : raw;
    return clean || String(hostTag || '').trim();
  }
  const GHOST_RING_X_PATH = 'M8.5 8.5L15.5 15.5M15.5 8.5L8.5 15.5';
  const GHOST_RING_RET_PATH = 'M10.5 16H13A3 3 0 0 0 13 10H8.2M10.8 7.5L8.2 10L10.8 12.5';

  function parseClusterCardDisplay(node) {
    const rawTitle = String(node?.title || 'Grouped items').trim();
    const childLen = Array.isArray(node?.children) ? node.children.length : 0;
    const numProp = Number(node?.count);
    const fallbackCount = Number.isFinite(numProp) && numProp > 0
      ? String(Math.round(numProp))
      : (childLen > 0 ? String(childLen) : '');
    const isChain = String(node?.key || node?.id || '').startsWith('cluster:chain:');
    const defaultUnit = isChain ? 'steps' : 'items';
    const dotMatch = rawTitle.match(/^(.*?)\s*[·•]\s*(\d+)\s*$/);
    if (dotMatch) {
      return {
        title: dotMatch[1].trim() || rawTitle,
        count: dotMatch[2],
        unit: defaultUnit,
      };
    }
    const leadMatch = rawTitle.match(/^(\d+)\s+(.+)$/);
    if (leadMatch) {
      const rest = leadMatch[2].trim();
      return {
        title: rest ? (rest.charAt(0).toUpperCase() + rest.slice(1)) : 'Settled steps',
        count: leadMatch[1],
        unit: /\bsteps?\b/i.test(rest) ? 'steps' : defaultUnit,
      };
    }
    return {
      title: rawTitle,
      count: fallbackCount,
      unit: fallbackCount ? defaultUnit : '',
    };
  }

  function setSvgFontSize(el, px) {
    if (!el || !el.style || !px) return;
    el.style.fontSize = `${Math.max(12, px)}px`;
  }
  function applyDenseCardMetrics(refs, box) {
    const dm = denseCardMetrics(box);
    refs.dm = dm;
    refs.leftPad = dm.padX;
    refs.wideInfo = dm.wideInfo;
    refs.textW = box.w - dm.padX - 10;
    setAttrs(refs.titleEl, { x: dm.padX, y: dm.titleY });
    setAttrs(refs.subEl, { x: dm.padX, y: dm.subY });
    setSvgFontSize(refs.titleEl, dm.titleFont);
    setSvgFontSize(refs.subEl, dm.metaFont);
    if (refs.footerLineEl) {
      setAttrs(refs.footerLineEl, { x1: dm.padX - 2, y1: dm.footerLineY, x2: box.w - (dm.padX - 2), y2: dm.footerLineY });
    }
    if (refs.footerTokEl) {
      setAttrs(refs.footerTokEl, { x: dm.padX, y: dm.footerY });
      setSvgFontSize(refs.footerTokEl, dm.metaFont);
    }
    if (refs.footerMetaEl) {
      refs.footerMetaEl.setAttribute('y', String(dm.footerY));
      setSvgFontSize(refs.footerMetaEl, dm.metaFont);
    }
    if (refs.hostBg) refs.hostBg.setAttribute('height', String(dm.pillH));
    if (refs.hostTxt) {
      refs.hostTxt.setAttribute('y', String(dm.pillTextY));
      setSvgFontSize(refs.hostTxt, dm.metaFont);
    }
    if (refs.retryBg) refs.retryBg.setAttribute('height', String(dm.pillH));
    if (refs.retryTxt) {
      refs.retryTxt.setAttribute('y', String(dm.pillTextY));
      setSvgFontSize(refs.retryTxt, dm.metaFont);
    }
    if (refs.statusBg) refs.statusBg.setAttribute('height', String(dm.pillH));
    if (refs.statusTxt) {
      refs.statusTxt.setAttribute('y', String(dm.pillTextY));
      setSvgFontSize(refs.statusTxt, dm.metaFont);
    }
    if (refs.hopEl) refs.hopEl.setAttribute('transform', tx(box.w - dm.hopXOff, dm.hopTopY));
    return dm;
  }
  function populateWitnessBadge(host, wit, effectiveBucket, rightX, baselineY, metaFont) {
    clearEl(host);
    if (!wit || (wit.dissent === 0 && effectiveBucket !== 'ok' && !wit.inReview)) {
      host.style.display = 'none';
      return 0;
    }
    if (wit.dissent > 0) {
      const w = metaFont >= 12.3 ? 64 : 60;
      const gx = Math.round(rightX - w);
      setAttrs(host, { class: 'node-wit-badge is-dissent', transform: tx(gx, baselineY - 12) });
      addTip(host, `Witness dissent (${wit.ok}/${wit.tot} approved, ${wit.dissent} dissented)`);
      addSvg(host, 'path', { class: 'node-wit-x', d: 'M1.5 3.5L7.5 9.5M7.5 3.5L1.5 9.5' });
      const dTxt = addSvg(host, 'text', { class: 'node-wit-text is-dissent', x: 11.5, y: 11.5 }, 'Dissent');
      if (metaFont) setSvgFontSize(dTxt, metaFont);
      host.style.display = '';
      return w;
    }
    if (wit.tot <= 0) {
      host.style.display = 'none';
      return 0;
    }
    const frac = `${wit.ok}/${wit.tot}`;
    const isOk = effectiveBucket === 'ok';
    const pillH = metaFont >= 12.3 ? 19 : 18;
    const textY = metaFont >= 12.3 ? 13.5 : 13;
    const w = Math.max(44, Math.round(frac.length * (metaFont >= 12.3 ? 7.5 : 7.2) + 24));
    const gx = Math.round(rightX - w);
    setAttrs(host, { class: `node-wit-badge ${isOk ? 'is-ok' : 'is-review'}`, transform: tx(gx, baselineY - 13) });
    addTip(host, isOk ? `Verified by ${frac} witnesses` : `In witness review (${frac} approved)`);
    addSvg(host, 'rect', { class: 'node-wit-bg', x: 0, y: 0, width: w, height: pillH, rx: 5 });
    addSvg(host, 'path', {
      class: 'node-wit-shield',
      d: 'M10.5 4.1L14.5 5.7V8.8C14.5 11.2 12.8 13.0 10.5 13.8C8.2 13.0 6.5 11.2 6.5 8.8V5.7L10.5 4.1Z',
    });
    const wTxt = addSvg(host, 'text', { class: 'node-wit-text', x: 19, y: textY }, frac);
    if (metaFont) setSvgFontSize(wTxt, metaFont);
    host.style.display = '';
    return w;
  }

  function createNodeElement(node, box, markerPrefix) {
    const isDense = node.shape === 'rect' && Boolean(node.dense);
    const g = svgEl('g', {
      class: isDense ? 'g-node is-dense' : 'g-node', role: 'button', tabindex: '-1',
      'data-node-key': node.key, 'data-kind': node.kind, 'data-id': node.id, transform: tx(box.x, box.y),
    });
    const tip = addTip(g, '');
    let [cp, stackEl, bgEl, accentEl, clusterRailEl, echoEl] = [null, null, null, null, null, null];
    let [topWashEl, mistEl, crownEl, leftStop0, leftStop1, mistStop0, topStop0] = [null, null, null, null, null, null, null];
    const safeKey = node.key.replace(/[^a-zA-Z0-9_-]/g, '_');
    const idSeed = `${markerPrefix}-n-${safeKey}`;
    if (node.shape === 'cluster') {
      const cClipId = `${idSeed}-cclip`;
      const cDefs = addSvg(g, 'defs', {});
      cp = addSvg(cDefs, 'clipPath', { id: cClipId });
      addSvg(cp, 'rect', { width: box.w, height: box.h, rx: 10 });
      stackEl = addSvg(g, 'rect', { class: 'node-stack', x: 5, y: 5, width: Math.max(20, box.w - 10), height: box.h, rx: 10 });
      bgEl = addSvg(g, 'rect', { class: 'node-bg', width: box.w, height: box.h, rx: 10 });
      const clipBody = addSvg(g, 'g', { class: 'node-clip-body', 'clip-path': `url(#${cClipId})` });
      clusterRailEl = addSvg(clipBody, 'rect', { class: 'node-cluster-rail', x: 0, y: 0, width: 5, height: box.h });
      echoEl = addSvg(g, 'rect', { class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 12 });
    } else if (node.shape === 'hex') {
      bgEl = addSvg(g, 'polygon', { class: 'node-bg', points: hexPoints(box.w, box.h, 0) });
      echoEl = addSvg(g, 'polygon', { class: 'node-echo', points: hexPoints(box.w, box.h, -2) });
    } else if (isDense) {
      const clipId = `${idSeed}-clip`;
      const leftGradId = `${idSeed}-lgrad`;
      const mistGradId = `${idSeed}-mist`;
      const topGradId = `${idSeed}-twash`;
      const defs = addSvg(g, 'defs', {});
      cp = addSvg(defs, 'clipPath', { id: clipId });
      addSvg(cp, 'rect', { width: box.w, height: box.h, rx: 10 });
      const lg = addSvg(defs, 'linearGradient', { id: leftGradId, x1: '0%', y1: '0%', x2: '0%', y2: '100%' });
      leftStop0 = addSvg(lg, 'stop', { offset: '0%', 'stop-color': '#4f8cff' });
      leftStop1 = addSvg(lg, 'stop', { offset: '100%', 'stop-color': '#f59e0b' });
      const mg = addSvg(defs, 'radialGradient', { id: mistGradId, cx: '94%', cy: '30%', r: '64%' });
      mistStop0 = addSvg(mg, 'stop', { offset: '0%', 'stop-color': '#f59e0b', 'stop-opacity': '0.24' });
      addSvg(mg, 'stop', { offset: '74%', 'stop-color': '#f59e0b', 'stop-opacity': '0' });
      const tg = addSvg(defs, 'linearGradient', { id: topGradId, x1: '0%', y1: '0%', x2: '0%', y2: '100%' });
      topStop0 = addSvg(tg, 'stop', { offset: '0%', 'stop-color': '#4f8cff', 'stop-opacity': '0.12' });
      addSvg(tg, 'stop', { offset: '48%', 'stop-color': '#4f8cff', 'stop-opacity': '0' });

      bgEl = addSvg(g, 'rect', { class: 'node-bg', width: box.w, height: box.h, rx: 10 });
      const clipBody = addSvg(g, 'g', { class: 'node-clip-body', 'clip-path': `url(#${clipId})` });
      topWashEl = addSvg(clipBody, 'rect', { class: 'node-top-wash', x: 0, y: 0, width: box.w, height: box.h, fill: `url(#${topGradId})` });
      mistEl = addSvg(clipBody, 'rect', { class: 'node-mist', x: 0, y: 0, width: box.w, height: box.h, fill: `url(#${mistGradId})` });
      accentEl = addSvg(clipBody, 'rect', { class: 'node-accent', x: 0, y: 6, width: 3, height: Math.max(10, box.h - 6), fill: `url(#${leftGradId})` });
      crownEl = addSvg(clipBody, 'g', { class: 'node-crown' });
      echoEl = addSvg(g, 'rect', { class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 12 });
    } else {
      const clipId = `${markerPrefix}-clip-${safeKey}`;
      cp = addSvg(g, 'clipPath', { id: clipId });
      addSvg(cp, 'rect', { width: box.w, height: box.h, rx: 7 });
      bgEl = addSvg(g, 'rect', { class: 'node-bg', width: box.w, height: box.h, rx: 7 });
      accentEl = addSvg(g, 'rect', { class: 'node-accent', x: 0, y: 0, width: 3, height: box.h, 'clip-path': `url(#${clipId})` });
      echoEl = addSvg(g, 'rect', { class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 9 });
    }
    const leftPad = node.shape === 'hex' ? 17 : (node.shape === 'cluster' ? 16 : (isDense ? 14 : 12));
    const textX = (isDense || node.shape === 'cluster') ? leftPad : (leftPad + 18);
    const refs = {
      isDense, shape: node.shape, leftPad, idSeed, tip, bgEl, stackEl, accentEl, clusterRailEl,
      topWashEl, mistEl, crownEl, leftStop0, leftStop1, mistStop0, topStop0,
      clipRectEl: cp ? cp.firstChild : null, echoEl,
      glyphHost: addSvg(g, 'g', {
        class: 'node-glyph',
        transform: tx(leftPad, node.shape === 'cluster' ? 14 : (isDense ? 14 : 13)),
        ...((isDense || node.shape === 'cluster') ? { style: 'display:none' } : {}),
      }),
      titleEl: addSvg(g, 'text', { class: 'node-title', x: textX, y: node.shape === 'cluster' ? Math.round(box.h * 0.43) : (isDense ? 28 : 23) }),
      subEl: addSvg(g, 'text', { class: 'node-sub', x: textX, y: node.shape === 'cluster' ? Math.round(box.h * 0.75) : (isDense ? 47 : 41) }),
      boxX: box.x, boxY: box.y, boxW: box.w, boxH: box.h,
      textW: box.w - textX - (node.shape === 'hex' ? 14 : 11),
      glyphId: '', modelBadgeSig: '', modelBadgeW: 0, modelBadgeH: 0, crownSig: '', gradSig: '',
    };
    if (node.shape === 'cluster') {
      refs.clusterCountEl = addSvg(g, 'text', {
        class: 'node-cluster-count',
        x: box.w - 14,
        y: Math.round(box.h * 0.45),
        'text-anchor': 'end',
        style: 'font-size:18px;display:none',
      });
      refs.clusterUnitEl = addSvg(g, 'text', {
        class: 'node-cluster-unit',
        x: box.w - 14,
        y: Math.round(box.h * 0.76),
        'text-anchor': 'end',
        style: 'font-size:12px;display:none',
      });
    }
    if (node.shape === 'rect') {
      refs.ghostRingEl = addSvg(g, 'g', {
        class: 'node-ghost-ring',
        'data-ring-kind': 'cancelled',
        'aria-hidden': 'true',
        transform: tx(leftPad, isDense ? 17 : 14),
        style: 'display:none',
      });
      refs.ghostRingCircle = addSvg(refs.ghostRingEl, 'circle', {
        class: 'node-ghost-ring-circle', cx: 12, cy: 12, r: 10.5,
      });
      refs.ghostRingMark = addSvg(refs.ghostRingEl, 'path', {
        class: 'node-ghost-ring-mark', d: GHOST_RING_X_PATH,
      });
      refs.modelPillEl = addSvg(g, 'g', { class: 'node-model-pill', style: 'display:none' });
      if (isDense) {
        refs.witPipsEl = addSvg(g, 'g', { class: 'node-wit-pips', style: 'display:none' });
        refs.footerLineEl = addSvg(g, 'line', { class: 'node-footer-line', x1: 12, y1: 56, x2: box.w - 12, y2: 56, style: 'display:none' });
        refs.footerTokEl = addSvg(g, 'text', { class: 'node-footer-tok', x: 14, y: 72 });
        const hp = mkPill(g, 'node-host-pill', '', 48, 18, 5, 'node-host-text', 6, 13);
        Object.assign(refs, { hostPillEl: hp.g, hostTip: hp.tip, hostBg: hp.bg, hostTxt: hp.txt });
        refs.footerMetaEl = addSvg(g, 'text', { class: 'node-footer-meta', x: box.w - 12, y: 72, 'text-anchor': 'end' });
        const rp = mkPill(g, 'node-retry-pill', '', 28, 18, 4, 'node-retry-text', 6, 13);
        Object.assign(refs, { retryPillEl: rp.g, retryBg: rp.bg, retryTxt: rp.txt });
        refs.witBadgeEl = addSvg(g, 'g', { class: 'node-wit-badge', style: 'display:none' });
      } else {
        refs.tokenEl = addSvg(g, 'text', { class: 'node-token', x: box.w - 10, y: 23, 'text-anchor': 'end', style: 'display:none' });
      }
      refs.hopEl = addSvg(g, 'g', {
        class: 'node-hop', role: 'button', tabindex: '-1', 'data-hop-conv': '', transform: tx(box.w - (isDense ? 36 : 29), isDense ? 16 : 5), style: 'display:none',
      });
      addTip(refs.hopEl, 'Open chat');
      addSpecs(refs.hopEl, [['rect', { class: 'node-hop-bg', width: 24, height: 24, rx: 5 }],
        ['path', { class: 'node-hop-arrow', d: 'M8.5 15.5L15.5 8.5M10 8.5H15.5V14' }]]);
      const sb = mkPill(g, 'node-subswarm-badge', 'Open child swarm', 48, 18, 9, 'subswarm-badge-text', 7, 13,
        { role: 'button', tabindex: '-1', 'data-subswarm-id': '' });
      setAttrs(sb.bg, { class: 'subswarm-badge-bg' });
      Object.assign(refs, { subBadgeEl: sb.g, subBadgeBg: sb.bg, subBadgeTxt: sb.txt });
      const sp = mkPill(g, 'node-status-pill', '', 64, 18, 9, 'node-status-text', 7, 13);
      Object.assign(refs, { statusPillEl: sp.g, statusTip: sp.tip, statusBg: sp.bg, statusTxt: sp.txt });
      if (isDense) applyDenseCardMetrics(refs, box);
    }
    g._refs = refs;
    return g;
  }

  function updateNodeGeometry(g, node, box) {
    const refs = g?._refs;
    if (!refs || !box || (
      refs.boxX === box.x && refs.boxY === box.y && refs.boxW === box.w && refs.boxH === box.h
      && (!refs.isDense || refs.wideInfo === Boolean(box.wideInfo))
    )) return;
    g.setAttribute('transform', tx(box.x, box.y));
    if (refs.boxW !== box.w || refs.boxH !== box.h || (refs.isDense && refs.wideInfo !== Boolean(box.wideInfo))) {
      if (refs.shape === 'hex') {
        refs.bgEl?.setAttribute('points', hexPoints(box.w, box.h, 0));
        refs.echoEl?.setAttribute('points', hexPoints(box.w, box.h, -2));
      } else {
        setAttrs(refs.echoEl, { width: box.w + 4, height: box.h + 4 });
        [refs.clipRectEl, refs.bgEl, refs.topWashEl, refs.mistEl].forEach((el) => el && setAttrs(el, { width: box.w, height: box.h }));
        if (refs.shape === 'cluster') {
          setAttrs(refs.stackEl, { width: Math.max(20, box.w - 10), height: box.h });
          refs.clusterRailEl?.setAttribute('height', String(box.h));
          refs.titleEl?.setAttribute('y', String(Math.round(box.h * 0.43)));
          refs.subEl?.setAttribute('y', String(Math.round(box.h * 0.75)));
          refs.clusterCountEl && setAttrs(refs.clusterCountEl, { x: box.w - 14, y: Math.round(box.h * 0.45) });
          refs.clusterUnitEl && setAttrs(refs.clusterUnitEl, { x: box.w - 14, y: Math.round(box.h * 0.76) });
        } else if (refs.isDense) {
          refs.accentEl?.setAttribute('height', String(Math.max(10, box.h - 6)));
          applyDenseCardMetrics(refs, box);
          refs.crownSig = '';
        } else {
          refs.accentEl?.setAttribute('height', String(box.h));
          refs.footerLineEl?.setAttribute('x2', String(box.w - 10));
          refs.footerMetaEl?.setAttribute('x', String(box.w - 10));
          refs.hopEl?.setAttribute('transform', tx(box.w - 29, 5));
          refs.tokenEl?.setAttribute('x', String(box.w - 10));
        }
      }
      if (!refs.isDense) {
        const textX = refs.shape === 'cluster'
          ? (refs.leftPad || 16)
          : ((refs.leftPad || (refs.shape === 'hex' ? 17 : 12)) + 18);
        refs.textW = box.w - textX - (refs.shape === 'hex' ? 14 : 11);
      }
    }
    Object.assign(refs, { boxX: box.x, boxY: box.y, boxW: box.w, boxH: box.h });
  }

  function createEdgeElement(edge, geom, markerId) {
    const g = svgEl('g', { class: 'g-edge', 'data-edge-key': edge.key, 'data-edge-kind': edge.kind });
    const path = addSvg(g, 'path', { d: geom.d, 'marker-end': `url(#${markerId})` });
    let lblGroup = null;
    let lblBg = null;
    let lblText = null;
    let lblW = 0;
    if (edge.label) {
      lblGroup = svgEl('g', { class: `edge-label-group${edge.isBranchCondition ? ' is-branch' : ''}`, 'data-edge-label-key': edge.key });
      const txt = trim(edge.label, 18);
      lblW = Math.max(36, txt.length * 6.8 + 14);
      lblBg = addSvg(lblGroup, 'rect', { class: 'edge-label-bg', x: geom.lx - lblW / 2, y: geom.ly - 10, width: lblW, height: 20, rx: 10 });
      lblText = addSvg(lblGroup, 'text', { class: 'edge-label-text', x: geom.lx, y: geom.ly + 4, 'text-anchor': 'middle' }, txt);
    }
    g._refs = { path, lblGroup, lblBg, lblText, lblW, geomSig: `${geom.d}|${geom.lx},${geom.ly}` };
    return g;
  }
  function updateEdgeGeometry(g, geom) {
    const refs = g?._refs;
    if (!refs || !geom) return;
    const sig = `${geom.d}|${geom.lx},${geom.ly}`;
    if (refs.geomSig === sig) return;
    refs.geomSig = sig;
    refs.path.setAttribute('d', geom.d);
    if (refs.lblGroup && refs.lblBg && refs.lblText) {
      setAttrs(refs.lblBg, { x: geom.lx - refs.lblW / 2, y: geom.ly - 10 });
      setAttrs(refs.lblText, { x: geom.lx, y: geom.ly + 4 });
    }
  }
  function makeDockHopButton(x, y, swarmId, titleText) {
    const hop = svgEl('g', {
      class: 'dock-hop', role: 'button', tabindex: '-1', 'data-subswarm-id': swarmId,
      transform: `translate(${x},${y})`, 'aria-label': `Open child swarm ${titleText || swarmId}`,
    });
    addTip(hop, `Open ${titleText || swarmId}`);
    addSpecs(hop, [['rect', { class: 'dock-hop-bg', width: 20, height: 20, rx: 4 }],
      ['path', { class: 'dock-hop-arrow', d: 'M6.5 13.5L13.5 6.5M8 6.5H13.5V12' }]]);
    return hop;
  }
  function appendDockStem(parent, cx, y0, h, bucket) {
    const g = addSvg(parent, 'g', { class: 'dock-stem', 'data-bucket': bucket || 'ok' });
    addSpecs(g, [
      ['path', { d: `M ${cx} ${y0} V ${y0 + h - 4}`, 'stroke-dasharray': '3 2.5' }],
      ['path', { class: 'dock-stem-head', d: `M ${cx - 3.8} ${y0 + h - 6.5} L ${cx} ${y0 + h - 1.5} L ${cx + 3.8} ${y0 + h - 6.5}` }],
    ]);
  }
  function makeDockChevron(x, y, isOpen) {
    const g = svgEl('g', { transform: `translate(${x},${y})` });
    addSvg(g, 'path', { class: isOpen ? 'dock-chevron is-open' : 'dock-chevron', d: 'M 4 2.5 L 8.5 6 L 4 9.5' });
    return g;
  }
  function makeDockDepthPill(x, y, depthTxt) {
    const txt = String(depthTxt || '');
    const pillW = Math.max(30, Math.round(txt.length * 6.8 + 12));
    const g = svgEl('g', { class: 'dock-depth-pill', transform: `translate(${x},${y})` });
    addSpecs(g, [['rect', { class: 'dock-depth-bg', width: pillW, height: 18, rx: 9 }],
      ['text', { class: 'dock-depth-text', x: pillW / 2, y: 13, 'text-anchor': 'middle' }, txt]]);
    return { el: g, w: pillW };
  }

  const DOCK_GLYPH_COLORS = {
    running: 'var(--info-fg)', waiting: 'var(--info-fg)', ok: 'var(--ok-fg)',
    waiting_hold: 'var(--ink-muted)', blocked: 'var(--warn-fg)', failed: 'var(--err-fg)',
    superseded: 'var(--superseded-fg, var(--ink-muted))',
    skipped: 'var(--ink-muted)', cancelled: 'var(--ink-muted)', bypassed: 'var(--ink-muted)',
  };
  const branchMetaStr = (br, sep = ' · ') => `${br.title || br.swarmId} (${br.depthLabel || ''}) — ${br.statLabel || ''}`
    + `${br.tokenLabel ? `${sep}${br.tokenLabel} tok` : ''}`
    + `${br.durationLabel ? `${sep}${br.durationLabel}` : ''}${br.witnessSummary ? `${sep}${br.witnessSummary}` : ''}`;

  function renderDockProgressBar(g, br, drawerW, barY) {
    const segs = dockProgressSegments(br);
    if (!segs.length) return;
    const skin = getDockProgressStyle();
    const barW = Math.max(40, drawerW - DOCK.DRAWER_PAD * 2);
    const barG = addSvg(g, 'g', {
      class: 'dock-prog-bar', 'data-skin': skin, transform: tx(DOCK.DRAWER_PAD, barY),
      'aria-label': `Sub-swarm progress (${skin})`,
    });
    const isStudio = skin === 'studio';
    const isPulse = skin === 'pulse';
    const isEq = skin === 'equalizer';
    const isHatch = skin === 'hatch';
    const isCharge = skin === 'charge';
    const isBreakout = skin === 'breakout';

    let defsEl = null;
    const ensureDefs = () => (defsEl ||= addSvg(barG, 'defs', {}));

    if (isStudio) {
      addSvg(barG, 'rect', {
        class: 'dock-prog-rail', x: 0, y: 0, width: barW, height: 8, rx: 4,
        fill: 'color-mix(in srgb, var(--surface-bg, #111318) 68%, var(--surface-content, #151820))',
        stroke: 'var(--line, #2a303d)', 'stroke-width': 0.9,
      });
    }

    let hatchPatId = '';
    if (isHatch && segs.some((s) => s.bucket === 'running')) {
      hatchPatId = `dock-hatch-${++dockClipSeq}`;
      const pat = addSvg(ensureDefs(), 'pattern', {
        id: hatchPatId, class: 'dock-prog-hatch-pat', width: 6, height: 6,
        patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)',
      });
      addSvg(pat, 'rect', { width: 6, height: 6, fill: DOCK_PROG_COLORS.running });
      addSvg(pat, 'rect', { width: 3, height: 6, fill: '#38bdf8' });
    }

    let chargeGradId = '';
    if (isCharge && segs.some((s) => s.bucket === 'running')) {
      chargeGradId = `dock-charge-${++dockClipSeq}`;
      const grad = addSvg(ensureDefs(), 'linearGradient', { id: chargeGradId, x1: '0%', y1: '0%', x2: '100%', y2: '0%' });
      addSvg(grad, 'stop', { offset: '0%', 'stop-color': DOCK_PROG_COLORS.running });
      addSvg(grad, 'stop', { offset: '100%', 'stop-color': '#38bdf8' });
    }

    const padX = isStudio ? 2.5 : 0;
    const innerW = Math.max(20, barW - padX * 2);
    const gap = segs.length > 40 ? 1 : (segs.length > 24 ? 1.5 : (isEq ? 3 : 2.5));
    const segW = Math.max(1, (innerW - gap * (segs.length - 1)) / segs.length);

    segs.forEach((seg, idx) => {
      const sx = Number((padX + idx * (segW + gap)).toFixed(2));
      const sw = Number(segW.toFixed(2));
      const b = seg.bucket;
      const cls = `dock-prog-seg is-${b}`;
      const delay = `${((idx % 4) * 0.28).toFixed(2)}s`;

      if (isEq) {
        const sg = addSvg(barG, 'g', { class: cls, 'data-bucket': b, fill: DOCK_PROG_COLORS[b] || DOCK_PROG_COLORS.pending });
        addTip(sg, seg.label);
        const barGap = sw >= 9 ? 1.5 : 0.8;
        const mbW = Math.max(1, Number(((sw - barGap * 2) / 3).toFixed(2)));
        const heights = (b === 'ok' || b === 'failed') ? [7, 7, 7]
          : b === 'blocked' ? [5.5, 5.5, 5.5]
          : b === 'running' ? [4.5, 7, 5.5]
          : [2.5, 2.5, 2.5];
        for (let bi = 0; bi < 3; bi++) {
          const bh = heights[bi];
          const bx = Number((sx + bi * (mbW + barGap)).toFixed(2));
          const by = Number((7.5 - bh).toFixed(2));
          const attrs = {
            class: 'dock-prog-eq-bar', 'data-bar': bi, x: bx, y: by, width: mbW, height: bh, rx: 0.9,
          };
          if (b === 'running') {
            if (bi === 1) attrs.fill = '#38bdf8';
            attrs.style = `animation-delay:${((idx * 0.14) + bi * 0.16).toFixed(2)}s`;
          }
          addSvg(sg, 'rect', attrs);
        }
        return;
      }

      const segY = isStudio ? 2 : 1.5;
      const segH = isStudio ? 4 : 5;
      const rx = isPulse ? 2.5 : (isStudio ? 2 : 1.5);
      const rectAttrs = {
        class: cls, 'data-bucket': b, x: sx, y: segY, width: sw, height: segH, rx,
        fill: DOCK_PROG_COLORS[b] || DOCK_PROG_COLORS.pending,
      };
      if (isBreakout && b === 'running') {
        rectAttrs.fill = 'color-mix(in srgb, var(--accent-primary, #4f8cff) 28%, transparent)';
        rectAttrs.stroke = DOCK_PROG_COLORS.running;
        rectAttrs['stroke-width'] = 0.85;
      } else if (isHatch && b === 'running' && hatchPatId) {
        rectAttrs.fill = `url(#${hatchPatId})`;
      } else if (isCharge && b === 'running') {
        rectAttrs.fill = 'color-mix(in srgb, var(--accent-primary, #4f8cff) 20%, transparent)';
        rectAttrs.stroke = DOCK_PROG_COLORS.running;
        rectAttrs['stroke-width'] = 0.85;
      }
      const segEl = addSvg(barG, 'rect', rectAttrs);
      addTip(segEl, seg.label);

      if (isBreakout && b === 'running') {
        const r = sw >= 6 ? 2.1 : Math.max(1.2, sw * 0.35);
        const padBall = Math.min(sw / 2, r + 1.1);
        const travel = Math.max(0, Number((sw - padBall * 2).toFixed(2)));
        const cx = Number((travel > 0 ? sx + padBall : sx + sw / 2).toFixed(2));
        addSvg(barG, 'circle', {
          class: 'dock-prog-ball', cx, cy: 4, r: Number(r.toFixed(2)), fill: '#38bdf8',
          style: `--dock-ball-dx:${travel}px;animation-delay:${delay}`,
        });
      } else if (isCharge && b === 'running' && sw > 3) {
        const fillW = Math.max(1.5, Number(((sw - 1.6) * 0.68).toFixed(2)));
        addSvg(barG, 'rect', {
          class: 'dock-prog-charge-fill', x: Number((sx + 0.8).toFixed(2)), y: 2.2,
          width: fillW, height: 3.6, rx: 1,
          fill: chargeGradId ? `url(#${chargeGradId})` : '#38bdf8',
          style: `animation-delay:${delay}`,
        });
      } else if (isStudio && b === 'running' && sw > 4) {
        addSvg(barG, 'rect', {
          class: 'dock-prog-sheen', x: Number((sx + 0.8).toFixed(2)), y: 2.4,
          width: Number(Math.max(2, sw * 0.42).toFixed(2)), height: 3.2, rx: 1.5,
          fill: '#38bdf8', opacity: 0.55, style: `animation-delay:${delay}`,
        });
      }
    });
  }

  function renderDockTaskCard(g, br, t, tx, bodyY) {
    const rawName = String(t.name || t.title || '').trim();
    const displayTitle = humanizeTaskTitle(t.title || t.name || '');
    const dockGhost = isGhostBucket(t.bucket) || isGhostBucket(t.status);
    const dockHold = t.bucket === 'waiting_hold' || String(t.status || '').trim().toLowerCase() === 'waiting_hold';
    const tg = addSvg(g, 'g', {
      class: `dock-task is-dense${dockGhost ? ' is-ghost' : ''}${dockHold ? ' is-hold' : ''}`, role: 'button', tabindex: '-1',
      'data-bucket': dockHold ? 'waiting_hold' : (t.bucket || 'ok'),
      'data-ghost': dockGhost ? 'true' : 'false',
      'data-subswarm-id': br.swarmId,
      ...(rawName ? { 'data-task-name': rawName } : {}),
      transform: `translate(${tx},${bodyY})`,
    });
    const fullM = t.modelBadge?.fullLabel || t.modelTag || '';
    const tMeta = [
      t.hostTag ? `Host: ${t.hostFull || t.hostTag} (Comlink)` : '', fullM ? `Model: ${fullM}` : '',
      t.durationLabel ? `Duration: ${t.durationLabel}` : '',
      t.genLabel ? `Gen: ${t.genLabel} (${t.isRetry ? 'retry ' : ''}attempt ${t.genLabel.slice(1)})` : '',
      t.tokenLabel ? `Tokens: ${t.tokenLabel}` : '',
    ].filter(Boolean).join(' · ');
    const tWit = t.witnessPips?.length ? `\nWitnesses: ${t.witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}` : '';
    const tipTitle = (displayTitle && rawName && displayTitle !== rawName)
      ? `${displayTitle} (${rawName})` : (rawName || displayTitle);
    const tipHead = t.subtitle ? `${tipTitle} — ${t.subtitle}` : tipTitle;
    addTip(tg, `${tipHead}${tMeta ? `\n${tMeta}` : ''}${tWit}\nClick to open ${br.title || br.swarmId || 'child swarm'}`);
    const clipId = `dock-clip-${++dockClipSeq}`;
    const cp = addSvg(tg, 'clipPath', { id: clipId });
    addSvg(cp, 'rect', { width: DOCK.TASK_W, height: DOCK.TASK_H, rx: 7 });
    addSpecs(tg, [
      ['rect', { class: 'dock-task-bg', width: DOCK.TASK_W, height: DOCK.TASK_H, rx: 7 }],
      ['rect', { class: 'dock-task-accent', x: 0, y: 0, width: 3.5, height: DOCK.TASK_H, 'clip-path': `url(#${clipId})` }],
    ]);
    const gHost = addSvg(tg, 'g', {
      class: 'dock-task-glyph', transform: 'translate(10,9)', style: `color:${DOCK_GLYPH_COLORS[t.bucket] || 'var(--ink-muted)'}`,
    });
    populateGlyphHost(gHost, glyphIdForNode(dockHold ? 'waiting_hold' : t.bucket));
    let mRes = 9;
    const badge = t.modelBadge || (t.modelTag ? N.fmt?.resolveModelBadge?.(t.modelTag, N.state?.models) : null);
    if (badge && (badge.fullLabel || badge.text)) {
      const mp = addSvg(tg, 'g', { class: 'dock-task-model-badge' });
      const dims = populateModelBadge(mp, badge, { variant: 'dock', maxHeight: 18 });
      const bw = dims.w || 18;
      const my = badge.kind === 'pill' ? 6 : Math.round(5 + Math.max(0, 18 - (dims.h || 18)) / 2);
      mp.setAttribute('transform', `translate(${DOCK.TASK_W - bw - 8},${my})`);
      mRes = Math.ceil(bw) + 13;
    }
    addSvg(tg, 'text', { class: 'dock-task-title', x: 26, y: 19 },
      trim(displayTitle, Math.max(7, Math.floor((DOCK.TASK_W - 26 - mRes) / 7.0))));
    const pipHost = addSvg(tg, 'g', { class: 'node-wit-pips', style: 'display:none' });
    const pipsRes = populateWitnessPips(pipHost, t.witnessPips || [], DOCK.TASK_W - 10, 31);
    const dockSub = t.subtitle || (dockHold ? 'On hold' : (dockGhost && formatStatusLabel ? formatStatusLabel(t.bucket || t.status) : ''));
    addSvg(tg, 'text', { class: 'dock-sub', x: 10, y: 35 }, trim(dockSub, Math.max(8, Math.floor((DOCK.TASK_W - 20 - pipsRes) / 6.7))));
    addSvg(tg, 'line', { class: 'dock-task-line', x1: 10, y1: 44, x2: DOCK.TASK_W - 10, y2: 44 });
    const metaCh = (t.durationLabel ? t.durationLabel.length + 3 : 0) + (t.genLabel ? t.genLabel.length : 0);
    const dLeft = Math.max(5, Math.floor((DOCK.TASK_W - 24 - metaCh * 6.5) / 7.0));
    const tkTxt = t.tokenLabel
      ? (t.hostTag && (t.tokenLabel.length + 3 + t.hostTag.length <= dLeft) ? `${t.tokenLabel} · ${t.hostTag}` : t.tokenLabel)
      : (t.hostTag ? trim(t.hostTag, dLeft) : '—');
    addSvg(tg, 'text', { class: t.hostTag && !t.tokenLabel ? 'dock-task-tok is-host' : 'dock-task-tok', x: 10, y: 57 }, tkTxt);
    if (t.durationLabel || t.genLabel) {
      populateMetaLine(addSvg(tg, 'text', { class: 'dock-task-meta', x: DOCK.TASK_W - 10, y: 57, 'text-anchor': 'end' }),
        t.durationLabel || '', t.genLabel || '', Boolean(t.isRetry), 'dock-task-gen');
    }
  }

  function renderDockInto(container, dock, metrics, ox, oy, parentBucket) {
    if (!dock || !metrics) return;
    let curY = oy;
    const centerX = ox + metrics.w / 2;
    const addStackBg = (host, w, h, cls, layers) => {
      if (layers >= 2) addSvg(host, 'rect', { class: `dock-stack-layer ${cls} is-deep`.trim(), x: 6, y: 8, width: w - 12, height: h, rx: 7 });
      if (layers >= 1) addSvg(host, 'rect', { class: `dock-stack-layer ${cls}`.trim(), x: 3, y: 4, width: w - 6, height: h, rx: 7 });
      addSvg(host, 'rect', { class: cls ? `dock-card-bg ${cls}` : 'dock-card-bg', width: w, height: h, rx: 7 });
    };
    const dockMetaStr = (br) => [br.tokenLabel, br.durationLabel, br.statLabel].filter(Boolean).join(' · ');
    for (const sec of metrics.sections) {
      const sx = Math.round(centerX - sec.w / 2);
      if (sec.kind === 'single') {
        const br = sec.branch;
        const g = addSvg(container, 'g', {
          class: 'dock-single', role: 'button', tabindex: '-1',
          'data-bucket': br.bucket || parentBucket || 'ok', 'data-dock-toggle': br.swarmId,
          transform: tx(sx, curY), 'aria-label': `Expand child swarm ${br.title} (${br.depthLabel}, ${br.statLabel})`,
        });
        addTip(g, `${branchMetaStr(br)}\nClick to expand inline; click ↗ to focus swarm.`);
        addStackBg(g, sec.w, sec.cardH, '', sec.stackLayers);
        g.appendChild(makeDockChevron(8, 9, false));
        const dp = br.depthLabel ? makeDockDepthPill(0, 6, br.depthLabel) : null;
        addSvg(g, 'text', { class: 'dock-title', x: 24, y: 19 },
          trim(br.title || br.swarmId, Math.max(8, Math.floor((sec.w - 53 - (dp ? dp.w + 8 : 4)) / 7.1))));
        if (dp) {
          dp.el.setAttribute('transform', tx(sec.w - 29 - dp.w, 6));
          g.appendChild(dp.el);
        }
        const subParts = [br.tokenLabel, br.durationLabel, br.descendantCount > 1 ? `${br.descendantCount}x` : ''].filter(Boolean);
        const leftSub = subParts.length ? subParts.join(' · ')
          : (br.descendantCount > 1 ? `${br.descendantCount} nested swarms` : `${br.taskCount || 0} task${br.taskCount === 1 ? '' : 's'}`);
        const statStr = br.statLabel || '';
        const leftMax = Math.max(10, Math.floor((sec.w - 20 - (statStr ? statStr.length * 7.0 + 10 : 0)) / 6.7));
        addSvg(g, 'text', { class: 'dock-sub', x: 10, y: 42 }, trim(leftSub, leftMax));
        addSvg(g, 'text', { class: 'dock-stat', x: sec.w - 10, y: 42, 'text-anchor': 'end' }, statStr);
        g.appendChild(makeDockHopButton(sec.w - 25, 5, br.swarmId, br.title));
      } else if (sec.kind === 'drawer') {
        const br = sec.branch;
        const g = addSvg(container, 'g', { class: 'dock-drawer', 'data-bucket': br.bucket || 'ok', transform: tx(sx, curY) });
        addSvg(g, 'rect', { class: 'dock-drawer-bg', width: sec.w, height: sec.h, rx: 8 });
        const hdr = addSvg(g, 'g', {
          class: 'dock-drawer-hdr', role: 'button', tabindex: '-1',
          'data-dock-toggle': br.swarmId, 'aria-label': `Collapse child swarm ${br.title}`,
        });
        addTip(hdr, `${branchMetaStr(br)}\nClick to collapse.`);
        addSvg(hdr, 'rect', { class: 'dock-hit', x: 2, y: 2, width: Math.max(40, sec.w - 32), height: DOCK.DRAWER_HDR, rx: 6 });
        hdr.appendChild(makeDockChevron(10, 10, true));
        let rightX = sec.w - 32;
        for (const [val, cls, mult] of [[br.statLabel, 'dock-stat', 6.9], [br.durationLabel, 'dock-hdr-dur', 6.8], [br.tokenLabel, 'dock-hdr-tok', 7.0]]) {
          if (!val) continue;
          addSvg(hdr, 'text', { class: cls, x: rightX, y: 20, 'text-anchor': 'end' }, val);
          rightX -= Math.round(val.length * mult + 10);
        }
        const dp = br.depthLabel ? makeDockDepthPill(0, 7, br.depthLabel) : null;
        const tStr = trim(br.title || br.swarmId, Math.max(6, Math.floor((rightX - 26 - (dp ? dp.w + 10 : 4)) / 7.2)));
        addSvg(hdr, 'text', { class: 'dock-drawer-title', x: 26, y: 20 }, tStr);
        if (dp) {
          dp.el.setAttribute('transform', tx(Math.max(26, Math.min(rightX - dp.w - 2, 26 + Math.round(tStr.length * 7.1) + 7)), 7));
          hdr.appendChild(dp.el);
        }
        g.appendChild(makeDockHopButton(sec.w - 26, 6, br.swarmId, br.title));
        if (sec.progH > 0) renderDockProgressBar(g, br, sec.w, DOCK.DRAWER_HDR + 4);
        let bodyY = DOCK.DRAWER_PAD + DOCK.DRAWER_HDR + (sec.progH || 0);
        if (br.loading && !br.tasks?.length) {
          addSvg(g, 'text', { class: 'dock-sub', x: DOCK.DRAWER_PAD, y: bodyY + 15 }, 'Loading child swarm…');
        } else {
          for (const row of (sec.rows || [])) {
            let rx = Math.round((sec.w - row._w) / 2);
            row.forEach((it, idx) => {
              const t = it.task;
              const tileX = rx + Math.floor((it.fw - DOCK.TASK_W) / 2);
              renderDockTaskCard(g, br, t, tileX, bodyY);
              if (idx < row.length - 1) {
                const ax1 = tileX + DOCK.TASK_W + 2;
                const ax2 = rx + it.fw + DOCK.TASK_GAP_X + Math.floor((row[idx + 1].fw - DOCK.TASK_W) / 2) - 2;
                const ay = bodyY + DOCK.TASK_H / 2;
                if (ax2 > ax1 + 4) {
                  addSvg(g, 'path', {
                    class: 'dock-mini-arrow',
                    d: `M ${ax1} ${ay} H ${ax2 - 2} M ${ax2 - 5.5} ${ay - 3.2} L ${ax2 - 1} ${ay} L ${ax2 - 5.5} ${ay + 3.2}`,
                  });
                }
              }
              if (t.dock && it.subM) {
                appendDockStem(g, tileX + DOCK.TASK_W / 2, bodyY + DOCK.TASK_H, DOCK.STEM_H, t.dock.bucket || t.bucket);
                renderDockInto(g, t.dock, it.subM, rx + Math.floor((it.fw - it.subM.w) / 2), bodyY + DOCK.TASK_H + DOCK.STEM_H, t.bucket);
              }
              rx += it.fw + DOCK.TASK_GAP_X;
            });
            bodyY += row._h + DOCK.TASK_GAP_Y;
          }
          if (br.orphanDock && sec.orphanMetrics) {
            renderDockInto(g, br.orphanDock, sec.orphanMetrics, Math.round((sec.w - sec.orphanMetrics.w) / 2), bodyY, br.bucket);
          } else if (!sec.rows?.length) addSvg(g, 'text', { class: 'dock-sub', x: DOCK.DRAWER_PAD, y: bodyY + 14 }, 'No tasks declared yet.');
        }
      } else if (sec.kind === 'folded') {
        const g = addSvg(container, 'g', { class: 'dock-folded', 'data-bucket': 'ok', transform: tx(sx, curY) });
        const hdr = addSvg(g, 'g', {
          class: 'dock-folded-hdr', role: 'button', tabindex: '-1', 'data-folded-toggle': dock.taskName,
          'aria-expanded': String(sec.open), 'aria-label': `${sec.open ? 'Collapse' : 'Expand'} ${sec.items.length} completed child swarms`,
        });
        addTip(hdr, `${sec.items.length} completed child swarm${sec.items.length === 1 ? '' : 's'} folded (${dock.foldedStatLabel}). `
          + `Click to ${sec.open ? 'collapse' : 'expand'}.`);
        addStackBg(hdr, sec.w, DOCK.FOLDED_HDR, 'is-ok', sec.open ? 0 : 2);
        hdr.appendChild(makeDockChevron(10, 10, sec.open));
        const rightTxt = [dock.foldedTokenLabel && `${dock.foldedTokenLabel} tok`, dock.foldedStatLabel].filter(Boolean).join(' · ');
        const lblMax = Math.max(10, Math.floor((sec.w - rightTxt.length * 6.8 - 40) / 6.9));
        addSvg(hdr, 'text', { class: 'dock-folded-label', x: 25, y: 20 }, trim(`${sec.items.length} completed folded`, lblMax));
        if (rightTxt) addSvg(hdr, 'text', { class: 'dock-stat is-ok', x: sec.w - 10, y: 20, 'text-anchor': 'end' }, rightTxt);
        if (sec.open) {
          const rowsTop = DOCK.FOLDED_HDR + 6;
          const barH = sec.items.length * DOCK.FOLDED_ROW_H + Math.max(0, sec.items.length - 1) * DOCK.FOLDED_ROW_GAP;
          addSvg(g, 'rect', { class: 'dock-folded-bar', x: 8, y: rowsTop, width: 2, height: barH, rx: 1 });
          sec.items.forEach((br, idx) => {
            const rw = sec.w - 16;
            const rg = addSvg(g, 'g', {
              class: 'dock-folded-row', role: 'button', tabindex: '-1', 'data-bucket': br.bucket || 'ok',
              'data-dock-toggle': br.swarmId, transform: tx(16, rowsTop + idx * (DOCK.FOLDED_ROW_H + DOCK.FOLDED_ROW_GAP)),
            });
            addTip(rg, branchMetaStr(br));
            addSvg(rg, 'rect', { class: 'dock-task-bg', width: rw, height: DOCK.FOLDED_ROW_H, rx: 6 });
            rg.appendChild(makeDockChevron(8, 8, false));
            const rm = dockMetaStr(br);
            const rMax = Math.max(8, Math.floor((rw - rm.length * 6.8 - (br.depthLabel ? br.depthLabel.length * 7.0 + 8 : 0) - 58) / 7.0));
            addSvg(rg, 'text', { class: 'dock-title', x: 23, y: 18 }, `${trim(br.title || br.swarmId, rMax)} ${br.depthLabel || ''}`.trimEnd());
            if (rm) addSvg(rg, 'text', { class: 'dock-stat', x: rw - 28, y: 18, 'text-anchor': 'end' }, rm);
            rg.appendChild(makeDockHopButton(rw - 24, 4, br.swarmId, br.title));
          });
        }
      }
      curY += sec.h + DOCK.GAP;
    }
  }
  const dockContentSig = (box, dock) => `${box.w},${box.h}:${getDockProgressStyle()}:${dock?.sig || ''}`;
  function createDockElement(node, box) {
    if (!node.dock || !box.dockM) return null;
    const g = svgEl('g', { class: 'g-dock', 'data-dock-for': node.key });
    const cx = box.x + box.w / 2;
    const stemTop = box.y + box.h;
    appendDockStem(g, cx, stemTop, DOCK.STEM_H, node.dock.bucket || node.bucket);
    renderDockInto(g, node.dock, box.dockM, Math.round(cx - box.dockM.w / 2), stemTop + DOCK.STEM_H, node.bucket);
    g._dockMeta = { contentSig: dockContentSig(box, node.dock), baseX: box.x, baseY: box.y };
    return g;
  }
  function ensureGraphHoverStyles() {
    if (typeof document === 'undefined' || !document.head || !document.getElementById) return;
    if (document.getElementById('nectere-graph-hover-css')) return;
    const s = document.createElement('style');
    s.id = 'nectere-graph-hover-css';
    s.textContent = [
      'svg[data-hovering="true"]:not([data-selected="true"]) .g-node:not([data-hover="true"]),',
      'svg[data-hovering="true"]:not([data-selected="true"]) .g-dock:not([data-hover="true"]),',
      'svg[data-hovering="true"]:not([data-selected="true"]) .g-edge:not([data-hover="true"]){opacity:.42}',
      'svg[data-hovering="true"]:not([data-selected="true"]) .g-node[data-hover="true"],',
      'svg[data-hovering="true"]:not([data-selected="true"]) .g-dock[data-hover="true"],',
      'svg[data-hovering="true"]:not([data-selected="true"]) .g-edge[data-hover="true"]{opacity:1}',
      '.g-node[data-hover="true"] .node-bg{stroke:var(--accent-primary)}',
      '.g-node[data-has-hop="true"][data-hover="true"] .node-hop{opacity:1;pointer-events:auto}',
      '.g-node[data-has-hop="true"][data-hover="true"] .node-token,',
      '.g-node[data-has-hop="true"][data-hover="true"] .node-model-pill{opacity:0}',
      '.g-edge[data-hover="true"] path{stroke:var(--ink-fg);stroke-opacity:.78;stroke-width:1.6}',
      '.edge-label-group[data-hover="true"]{opacity:1}',
    ].join('');
    document.head.appendChild(s);
  }

  /* ==================== LIVING ASCII FLOW-FIELD GRAPH GRID ==================== */
  const LA_CELL_W = 5;
  const LA_CELL_H = 7;
  const LA_BINS = 8;
  const LA_RAMP = ' .:-+=o*#@';
  const LA_FONT5X7 = {
    ' ': ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    '.': ['.....', '.....', '.....', '.....', '.....', '..#..', '.....'],
    ':': ['.....', '.....', '..#..', '.....', '.....', '..#..', '.....'],
    '-': ['.....', '.....', '.....', '.###.', '.....', '.....', '.....'],
    '+': ['.....', '.....', '..#..', '.###.', '..#..', '.....', '.....'],
    '=': ['.....', '.....', '.###.', '.....', '.###.', '.....', '.....'],
    'o': ['.....', '.....', '..##.', '.#..#', '.#..#', '..##.', '.....'],
    '*': ['.....', '..#..', '#.#.#', '.###.', '#.#.#', '..#..', '.....'],
    '#': ['.....', '.#.#.', '#####', '.#.#.', '#####', '.#.#.', '.....'],
    '@': ['..##.', '.#..#', '.#.##', '.#.##', '.#...', '..###', '.....'],
  };
  const LA_WEIGHTS = [[1.55, 3], [3.4, 6], [3.5, 10], [3.6, 14]];
  const LA_THEMES = {
    krypton:  { id: 'krypton',  elKey: 'kr', label: 'Krypton',  colors: ['#34d399', '#c084fc', '#f0fdf4'] },
    hydrogen: { id: 'hydrogen', elKey: 'h',  label: 'Hydrogen', colors: ['#f43f5e', '#38bdf8', '#ffe4e6'] },
    helium:   { id: 'helium',   elKey: 'he', label: 'Helium',   colors: ['#fbbf24', '#fb923c', '#fef3c7'] },
    neon:     { id: 'neon',     elKey: 'ne', label: 'Neon',     colors: ['#ff5722', '#ff9800', '#fff3c4'] },
    titanium: { id: 'titanium', elKey: 'ti', label: 'Titanium', colors: ['#60a5fa', '#38bdf8', '#f8fafc'] },
    argon:    { id: 'argon',    elKey: 'ar', label: 'Argon',    colors: ['#a855f7', '#6366f1', '#f3e8ff'] },
    off:      { id: 'off',      elKey: '',   label: 'Off',      colors: null },
  };
  const LA_THEME_ALIASES = {
    kr: 'krypton', krypton: 'krypton',
    h: 'hydrogen', hydrogen: 'hydrogen',
    he: 'helium', helium: 'helium',
    ne: 'neon', neon: 'neon',
    ti: 'titanium', titanium: 'titanium',
    ar: 'argon', argon: 'argon',
    off: 'off', static: 'off', none: 'off',
  };
  const LA_STORAGE_KEY = 'nectere.graphBgTheme';
  const LA_CHANNEL_NAME = 'nectere-graph-bg-theme';
  const LA_TEX_STORAGE_KEY = 'nectere.graphBgTexture';
  const LA_TEX_CHANNEL_NAME = 'nectere-graph-bg-texture';
  const LA_TEXTURE_ORDER = ['strokes', 'ascii', 'braille', 'hex', 'katakana', 'circuit', 'halftone', 'blocks', 'runes', 'topo'];
  const LA_TEXTURE_ALIASES = {
    strokes: 'strokes', stroke: 'strokes', wind: 'strokes', brush: 'strokes', default: 'strokes', flow: 'strokes',
    ascii: 'ascii', term: 'ascii', terminal: 'ascii',
    braille: 'braille', mist: 'braille', stipple: 'braille',
    hex: 'hex', binary: 'hex', hexbinary: 'hex',
    katakana: 'katakana', kana: 'katakana', cyber: 'katakana', cyberkatakana: 'katakana', matrix: 'katakana',
    circuit: 'circuit', pcb: 'circuit', traces: 'circuit', circuittraces: 'circuit', pcbtraces: 'circuit',
    halftone: 'halftone', dots: 'halftone', dotmatrix: 'halftone', dotsmatrix: 'halftone',
    blocks: 'blocks', quantum: 'blocks', quantumblocks: 'blocks', shade: 'blocks',
    runes: 'runes', constellation: 'runes', constellationrunes: 'runes',
    topo: 'topo', topographic: 'topo', contour: 'topo', contours: 'topo', topographiccontours: 'topo',
  };
  const cachedLivingAtlases = new Map();
  let currentGraphBgTexture = 'strokes';
  try {
    const savedTexInit = root.localStorage?.getItem(LA_TEX_STORAGE_KEY);
    if (savedTexInit) currentGraphBgTexture = normalizeGraphBgTexture(savedTexInit);
  } catch (_) {}

  function normalizeGraphBgTheme(raw) {
    const clean = String(raw || '').trim().toLowerCase();
    return LA_THEME_ALIASES[clean] || 'krypton';
  }

  function normalizeGraphBgTexture(raw) {
    const clean = String(raw || '').trim().toLowerCase().replace(/[\s_-]+/g, '');
    return LA_TEXTURE_ALIASES[clean] || 'strokes';
  }

  const LA_EXTRA_ASCII = {
    ',': ['.....', '.....', '.....', '.....', '.....', '..#..', '.#...'],
    ';': ['.....', '.....', '..#..', '.....', '.....', '..#..', '.#...'],
    '`': ['.#...', '..#..', '.....', '.....', '.....', '.....', '.....'],
    '~': ['.....', '.....', '.#.#.', '#.#..', '.....', '.....', '.....'],
    '/': ['....#', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    '\\': ['#....', '.#...', '..#..', '..#..', '...#.', '....#', '.....'],
    '|': ['..#..', '..#..', '..#..', '..#..', '..#..', '..#..', '.....'],
    'x': ['.....', '.....', '#...#', '.#.#.', '..#..', '.#.#.', '#...#'],
    '%': ['.#..#', '...#.', '..#..', '..#..', '.#...', '#..#.', '.....'],
    '&': ['.##..', '#..#.', '.##..', '#.#..', '#..#.', '.##.#', '.....'],
    '$': ['..#..', '.####', '#.#..', '.###.', '..#.#', '####.', '..#..'],
    'W': ['#...#', '#...#', '#...#', '#.#.#', '##.##', '#...#', '.....'],
  };

  const LA_BRAILLE_GLYPHS = {
    b0:  ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    b1:  ['.....', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b2:  ['.#...', '.....', '.....', '.....', '.....', '.....', '.....'],
    b3:  ['.#...', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b4:  ['...#.', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b5:  ['.#...', '.....', '.....', '.....', '.#...', '.....', '.....'],
    b6:  ['.#.#.', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b7:  ['.#...', '.....', '.#.#.', '.....', '.#...', '.....', '.....'],
    b8:  ['...#.', '.....', '.#.#.', '.....', '...#.', '.....', '.....'],
    b9:  ['.#.#.', '.....', '.#.#.', '.....', '.....', '.....', '.....'],
    b10: ['.#...', '.....', '...#.', '.....', '.#...', '.....', '...#.'],
    b11: ['.#.#.', '.....', '.#...', '.....', '.#.#.', '.....', '.....'],
    b12: ['.#...', '.....', '.#.#.', '.....', '.#.#.', '.....', '.....'],
    b13: ['.#.#.', '.....', '.#.#.', '.....', '.#...', '.....', '...#.'],
    b14: ['.#.#.', '.....', '.#.#.', '.....', '.#.#.', '.....', '.....'],
    b15: ['.#.#.', '.....', '.#.#.', '.....', '.#.#.', '.....', '.#.#.'],
  };

  const LA_HEX_GLYPHS = {
    h_dot: ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    '0': ['.##..', '#..#.', '#.##.', '##.#.', '#..#.', '.##..', '.....'],
    '1': ['..#..', '.##..', '..#..', '..#..', '..#..', '.###.', '.....'],
    '2': ['###..', '...#.', '..#..', '.#...', '#....', '####.', '.....'],
    '3': ['###..', '...#.', '.##..', '...#.', '...#.', '###..', '.....'],
    '4': ['#..#.', '#..#.', '####.', '...#.', '...#.', '...#.', '.....'],
    '5': ['####.', '#....', '###..', '...#.', '#..#.', '.##..', '.....'],
    '6': ['.##..', '#....', '###..', '#..#.', '#..#.', '.##..', '.....'],
    '7': ['####.', '...#.', '..#..', '..#..', '.#...', '.#...', '.....'],
    '8': ['.##..', '#..#.', '.##..', '#..#.', '#..#.', '.##..', '.....'],
    '9': ['.##..', '#..#.', '.###.', '...#.', '...#.', '##...', '.....'],
    A:   ['.##..', '#..#.', '#..#.', '####.', '#..#.', '#..#.', '.....'],
    B:   ['###..', '#..#.', '###..', '#..#.', '#..#.', '###..', '.....'],
    C:   ['.###.', '#....', '#....', '#....', '#....', '.###.', '.....'],
    D:   ['###..', '#..#.', '#..#.', '#..#.', '#..#.', '###..', '.....'],
    E:   ['####.', '#....', '###..', '#....', '#....', '####.', '.....'],
    F:   ['####.', '#....', '###..', '#....', '#....', '#....', '.....'],
  };

  const LA_KANA_GLYPHS = {
    sp:  ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot: ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    sub: ['.....', '.#...', '..#..', '.....', '.....', '.....', '.....'],
    no:  ['...#.', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    ri:  ['#..#.', '#..#.', '#..#.', '...#.', '..#..', '.#...', '.....'],
    i:   ['...#.', '..#..', '.##..', '#.#..', '..#..', '..#..', '.....'],
    to:  ['.#...', '.#...', '.###.', '.#...', '.#...', '.#...', '.....'],
    ni:  ['.....', '.###.', '.....', '.....', '####.', '.....', '.....'],
    ha:  ['.....', '.#.#.', '#...#', '#...#', '.....', '.....', '.....'],
    ko:  ['####.', '...#.', '...#.', '...#.', '...#.', '####.', '.....'],
    shi: ['#....', '.#...', '....#', '#..#.', '.##..', '.....', '.....'],
    tsu: ['#.#..', '#.#..', '...#.', '..#..', '..#..', '.#...', '.....'],
    ku:  ['.#...', '.###.', '#..#.', '...#.', '..#..', '.#...', '.....'],
    ta:  ['.#...', '.###.', '#..#.', '.##..', '..#..', '.#...', '.....'],
    na:  ['..#..', '####.', '..#..', '..#..', '.#...', '#....', '.....'],
    te:  ['.###.', '.....', '####.', '..#..', '.#...', '.#...', '.....'],
    ra:  ['.##..', '.....', '####.', '...#.', '..#..', '.#...', '.....'],
    wa:  ['####.', '#..#.', '#..#.', '...#.', '..#..', '.#...', '.....'],
    a:   ['####.', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    ka:  ['.#...', '####.', '.#.#.', '.#.#.', '#..#.', '..#..', '.....'],
    sa:  ['.#.#.', '####.', '.#.#.', '.#.#.', '...#.', '..#..', '.....'],
    mi:  ['.###.', '.....', '.###.', '.....', '..###', '.....', '.....'],
    ro:  ['####.', '#..#.', '#..#.', '#..#.', '#..#.', '####.', '.....'],
    mu:  ['..#..', '.#...', '#....', '####.', '...#.', '....#', '.....'],
    ma:  ['####.', '...#.', '..#..', '.#...', '..#..', '...#.', '.....'],
    mo:  ['.###.', '..#..', '####.', '..#..', '..#..', '..##.', '.....'],
    ki:  ['..#..', '####.', '..#..', '####.', '..#..', '...#.', '.....'],
    yo:  ['####.', '...#.', '####.', '...#.', '...#.', '####.', '.....'],
    e:   ['####.', '..#..', '..#..', '..#..', '..#..', '####.', '.....'],
    ne:  ['..#..', '####.', '..#..', '.##..', '#.#.#', '..#..', '.....'],
  };

  const LA_CIRCUIT_GLYPHS = {
    sp:     ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot:    ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    pad:    ['.....', '.....', '..#..', '.#.#.', '..#..', '.....', '.....'],
    hz:     ['.....', '.....', '.....', '#####', '.....', '.....', '.....'],
    vt:     ['..#..', '..#..', '..#..', '..#..', '..#..', '..#..', '..#..'],
    tl:     ['.....', '.....', '.....', '..###', '..#..', '..#..', '..#..'],
    tr:     ['.....', '.....', '.....', '###..', '..#..', '..#..', '..#..'],
    bl:     ['..#..', '..#..', '..#..', '..###', '.....', '.....', '.....'],
    br:     ['..#..', '..#..', '..#..', '###..', '.....', '.....', '.....'],
    teeR:   ['..#..', '..#..', '..#..', '..###', '..#..', '..#..', '..#..'],
    teeL:   ['..#..', '..#..', '..#..', '###..', '..#..', '..#..', '..#..'],
    teeD:   ['.....', '.....', '.....', '#####', '..#..', '..#..', '..#..'],
    teeU:   ['..#..', '..#..', '..#..', '#####', '.....', '.....', '.....'],
    plus:   ['..#..', '..#..', '..#..', '#####', '..#..', '..#..', '..#..'],
    dHz:    ['.....', '.....', '#####', '.....', '#####', '.....', '.....'],
    dVt:    ['.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.'],
    dCross: ['.#.#.', '.#.#.', '#####', '.#.#.', '#####', '.#.#.', '.#.#.'],
    viaH:   ['.....', '.....', '.###.', '#.#.#', '.###.', '.....', '.....'],
    viaV:   ['..#..', '.###.', '.#.#.', '.###.', '..#..', '..#..', '..#..'],
    dogF0:  ['.....', '...##', '..#..', '.#...', '##...', '.....', '.....'],
    dogF1:  ['....#', '...#.', '..#..', '.#...', '#....', '.....', '.....'],
    dogF2:  ['...##', '..##.', '.#.#.', '##...', '#....', '.....', '.....'],
    dogB0:  ['.....', '##...', '..#..', '...#.', '....#', '.....', '.....'],
    dogB1:  ['#....', '.#...', '..#..', '...#.', '....#', '.....', '.....'],
    dogB2:  ['##...', '.#.#.', '..##.', '...##', '....#', '.....', '.....'],
  };

  const LA_HALFTONE_GLYPHS = {
    h0: ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    h1: ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    h2: ['.....', '.....', '..#..', '.....', '..#..', '.....', '.....'],
    h3: ['.....', '.....', '..#..', '.###.', '..#..', '.....', '.....'],
    h4: ['.....', '.....', '.###.', '.###.', '.###.', '.....', '.....'],
    h5: ['.....', '..#..', '.###.', '.###.', '.###.', '..#..', '.....'],
    h6: ['.....', '.###.', '.###.', '#####', '.###.', '.###.', '.....'],
    h7: ['.....', '.###.', '#####', '#####', '#####', '.###.', '.....'],
    h8: ['..#..', '.###.', '#####', '#####', '#####', '.###.', '..#..'],
    h9: ['.###.', '#####', '#####', '#####', '#####', '#####', '.###.'],
    hA: ['.....', '.....', '.#...', '..#..', '.....', '.....', '.....'],
    hB: ['.....', '.....', '...#.', '..#..', '.....', '.....', '.....'],
  };

  const LA_BLOCK_GLYPHS = {
    b_sp:   ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    b_pt:   ['#....', '.....', '.....', '.....', '.....', '.....', '.....'],
    b_ul:   ['##...', '##...', '##...', '.....', '.....', '.....', '.....'],
    b_ur:   ['...##', '...##', '...##', '.....', '.....', '.....', '.....'],
    b_ll:   ['.....', '.....', '.....', '.....', '##...', '##...', '##...'],
    b_lr:   ['.....', '.....', '.....', '.....', '...##', '...##', '...##'],
    b_top:  ['#####', '#####', '#####', '.....', '.....', '.....', '.....'],
    b_bot:  ['.....', '.....', '.....', '.....', '#####', '#####', '#####'],
    b_left: ['##...', '##...', '##...', '##...', '##...', '##...', '##...'],
    b_rgt:  ['...##', '...##', '...##', '...##', '...##', '...##', '...##'],
    b_d1:   ['##...', '##...', '##...', '.....', '...##', '...##', '...##'],
    b_d2:   ['...##', '...##', '...##', '.....', '##...', '##...', '##...'],
    b_sh1:  ['#.#.#', '.....', '.#.#.', '.....', '#.#.#', '.....', '.#.#.'],
    b_sh2:  ['#.#.#', '.#.#.', '#.#.#', '.#.#.', '#.#.#', '.#.#.', '#.#.#'],
    b_q1:   ['#####', '#####', '#####', '.....', '##...', '##...', '##...'],
    b_q2:   ['#####', '#####', '#####', '.....', '...##', '...##', '...##'],
    b_q3:   ['##...', '##...', '##...', '.....', '#####', '#####', '#####'],
    b_q4:   ['...##', '...##', '...##', '.....', '#####', '#####', '#####'],
    b_sh3:  ['#####', '.#.#.', '#####', '#.#.#', '#####', '.#.#.', '#####'],
    b_frm:  ['#####', '#...#', '#.#.#', '#...#', '#.#.#', '#...#', '#####'],
    b_full: ['#####', '#####', '#####', '#####', '#####', '#####', '#####'],
  };

  const LA_RUNE_GLYPHS = {
    sp:    ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot:   ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    circ:  ['.....', '.....', '..#..', '.#.#.', '..#..', '.....', '.....'],
    plus:  ['.....', '..#..', '..#..', '#####', '..#..', '..#..', '.....'],
    mul:   ['.....', '#...#', '.#.#.', '..#..', '.#.#.', '#...#', '.....'],
    ring:  ['.....', '.###.', '#...#', '#...#', '#...#', '.###.', '.....'],
    diam:  ['..#..', '.#.#.', '#...#', '#...#', '.#.#.', '..#..', '.....'],
    star4h:['..#..', '..#..', '.#.#.', '##.##', '.#.#.', '..#..', '..#..'],
    star4s:['..#..', '.###.', '.###.', '#####', '.###.', '.###.', '..#..'],
    hex:   ['..#..', '.#.#.', '#...#', '#...#', '#...#', '.#.#.', '..#..'],
    hexC:  ['..#..', '.#.#.', '#...#', '#.#.#', '#...#', '.#.#.', '..#..'],
    star6: ['..#..', '#.#.#', '.###.', '.....', '.###.', '#.#.#', '..#..'],
    sun:   ['.....', '.###.', '#...#', '#.#.#', '#...#', '.###.', '.....'],
    star8: ['#.#.#', '.###.', '#####', '.###.', '#.#.#', '..#..', '.....'],
  };

  const LA_TOPO_GLYPHS = {
    sp:   ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot:  ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    tild: ['.....', '.....', '.##..', '#..##', '.....', '.....', '.....'],
    hz1:  ['.....', '.....', '.....', '#####', '.....', '.....', '.....'],
    hz2:  ['.....', '##.##', '..#..', '.....', '.#.#.', '##.##', '.....'],
    eq2:  ['.....', '.....', '#####', '.....', '#####', '.....', '.....'],
    tri:  ['.....', '#####', '.....', '#####', '.....', '#####', '.....'],
    triH: ['#####', '.....', '#####', '.....', '#####', '.....', '#####'],
    vt1:  ['..#..', '..#..', '..#..', '..#..', '..#..', '..#..', '..#..'],
    vt2:  ['.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.'],
    vt3:  ['#.#.#', '#.#.#', '#.#.#', '#.#.#', '#.#.#', '#.#.#', '#.#.#'],
    s1:   ['....#', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    s2:   ['...##', '..#..', '.#..#', '#..#.', '..#..', '.#...', '#....'],
    s3:   ['##.##', '#..#.', '.##..', '#..#.', '..##.', '#..#.', '.##..'],
    bs1:  ['#....', '.#...', '..#..', '..#..', '...#.', '....#', '.....'],
    bs2:  ['##...', '..#..', '#..#.', '.#..#', '..#..', '...#.', '....#'],
    bs3:  ['##.##', '.#..#', '..##.', '.#..#', '.##..', '.#..#', '##.##'],
  };

  function laBuildGlyphRows(normTex) {
    const rev = (g) => g.slice().reverse();
    const asciiSrc = Object.assign({}, LA_FONT5X7, LA_EXTRA_ASCII);
    const fillFromPools = (rampArr, tierPools) => {
      const out = [];
      for (let i = 0; i < LA_RAMP.length; i++) out.push(rev(rampArr[i] || rampArr[rampArr.length - 1]));
      for (let w = 0; w < LA_WEIGHTS.length; w++) {
        const pool = tierPools[w];
        for (let b = 0; b < LA_BINS; b++) out.push(rev(pool[b % pool.length]));
      }
      return out;
    };
    if (normTex === 'ascii') {
      const a = (ch) => asciiSrc[ch] || asciiSrc['.'];
      return fillFromPools(
        [' ', '.', ':', '-', '=', '+', '*', '#', '%', '@'].map(a),
        [
          ['.', ',', ':', ';', '-', '~', '`', '.'].map(a),
          ['-', '/', '+', '=', '|', '\\', '~', 'o'].map(a),
          ['*', 'x', '=', '+', 'o', '&', '%', '#'].map(a),
          ['#', '@', '%', '&', '#', '$', '@', 'W'].map(a),
        ]
      );
    }
    if (normTex === 'braille') {
      const br = (k) => LA_BRAILLE_GLYPHS[k];
      return fillFromPools(
        ['b0', 'b1', 'b3', 'b4', 'b6', 'b7', 'b9', 'b11', 'b13', 'b15'].map(br),
        [
          ['b1', 'b2', 'b3', 'b4', 'b5', 'b1', 'b2', 'b4'].map(br),
          ['b6', 'b7', 'b8', 'b9', 'b10', 'b7', 'b8', 'b6'].map(br),
          ['b11', 'b12', 'b13', 'b10', 'b11', 'b12', 'b14', 'b13'].map(br),
          ['b14', 'b15', 'b13', 'b14', 'b15', 'b14', 'b15', 'b13'].map(br),
        ]
      );
    }
    if (normTex === 'hex') {
      const hx = (k) => LA_HEX_GLYPHS[k] || LA_HEX_GLYPHS['0'];
      return fillFromPools(
        ['h_dot', '1', '7', 'C', '3', 'A', '5', '6', '0', '8'].map(hx),
        [
          ['0', '1', '0', '1', '7', '1', '0', 'C'].map(hx),
          ['2', '3', '4', '5', '7', 'C', 'F', '1'].map(hx),
          ['6', '9', 'A', 'D', 'E', '3', '5', 'F'].map(hx),
          ['8', 'B', '0', 'D', 'E', 'A', '6', '9'].map(hx),
        ]
      );
    }
    if (normTex === 'katakana') {
      const ka = (k) => LA_KANA_GLYPHS[k] || LA_KANA_GLYPHS.dot;
      return fillFromPools(
        ['sp', 'dot', 'sub', 'no', 'ni', 'to', 'ha', 'ku', 'ka', 'ro'].map(ka),
        [
          ['no', 'ri', 'to', 'ni', 'ha', 'ko', 'shi', 'i'].map(ka),
          ['tsu', 'ku', 'ta', 'na', 'ra', 'wa', 'te', 'a'].map(ka),
          ['ka', 'sa', 'e', 'mi', 'ro', 'mu', 'ma', 'mo'].map(ka),
          ['ki', 'yo', 'ne', 'ka', 'sa', 'ro', 'mo', 'ne'].map(ka),
        ]
      );
    }
    if (normTex === 'halftone') {
      const ht = (k) => LA_HALFTONE_GLYPHS[k];
      return fillFromPools(
        ['h0', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'h7', 'h8', 'h9'].map(ht),
        [
          ['h1', 'hA', 'h2', 'hB', 'h1', 'h2', 'hA', 'hB'].map(ht),
          ['h3', 'h4', 'h3', 'h4', 'h3', 'h4', 'h3', 'h2'].map(ht),
          ['h5', 'h6', 'h5', 'h6', 'h5', 'h6', 'h5', 'h6'].map(ht),
          ['h7', 'h8', 'h9', 'h8', 'h7', 'h9', 'h8', 'h9'].map(ht),
        ]
      );
    }
    if (normTex === 'blocks') {
      const bl = (k) => LA_BLOCK_GLYPHS[k];
      return fillFromPools(
        ['b_sp', 'b_pt', 'b_ul', 'b_sh1', 'b_bot', 'b_sh2', 'b_d1', 'b_q2', 'b_sh3', 'b_frm'].map(bl),
        [
          ['b_ul', 'b_ur', 'b_ll', 'b_lr', 'b_sh1', 'b_ul', 'b_lr', 'b_pt'].map(bl),
          ['b_top', 'b_bot', 'b_left', 'b_rgt', 'b_d1', 'b_d2', 'b_sh1', 'b_top'].map(bl),
          ['b_q1', 'b_q2', 'b_q3', 'b_q4', 'b_sh2', 'b_d1', 'b_d2', 'b_sh2'].map(bl),
          ['b_sh3', 'b_frm', 'b_full', 'b_sh3', 'b_frm', 'b_sh2', 'b_sh3', 'b_full'].map(bl),
        ]
      );
    }
    if (normTex === 'runes') {
      const rn = (k) => LA_RUNE_GLYPHS[k];
      return fillFromPools(
        ['sp', 'dot', 'circ', 'plus', 'mul', 'ring', 'diam', 'star4h', 'star4s', 'hex'].map(rn),
        [
          ['dot', 'circ', 'dot', 'circ', 'dot', 'plus', 'circ', 'dot'].map(rn),
          ['plus', 'mul', 'diam', 'ring', 'plus', 'mul', 'diam', 'circ'].map(rn),
          ['ring', 'diam', 'star4h', 'hex', 'sun', 'star6', 'star4h', 'mul'].map(rn),
          ['star4s', 'hexC', 'star8', 'sun', 'hex', 'star4s', 'star6', 'hexC'].map(rn),
        ]
      );
    }
    if (normTex === 'circuit') {
      const cc = (k) => LA_CIRCUIT_GLYPHS[k];
      const binTiers = [
        ['hz', 'dogF0', 'dogF1', 'viaV', 'vt', 'viaV', 'dogB1', 'dogB0'],
        ['viaH', 'bl', 'dogF1', 'tl', 'viaV', 'tr', 'dogB1', 'br'],
        ['teeD', 'teeR', 'dogF2', 'teeU', 'plus', 'teeL', 'dogB2', 'teeD'],
        ['dHz', 'dCross', 'dogF2', 'dVt', 'dCross', 'dVt', 'dogB2', 'dHz'],
      ];
      return fillFromPools(
        ['sp', 'dot', 'pad', 'hz', 'bl', 'teeR', 'teeU', 'plus', 'dHz', 'dCross'].map(cc),
        binTiers.map((row) => row.map(cc))
      );
    }
    if (normTex === 'topo') {
      const tp = (k) => LA_TOPO_GLYPHS[k];
      const binTiers = [
        ['tild', 's1', 's1', 's1', 'vt1', 'bs1', 'bs1', 'bs1'],
        ['hz2', 's1', 's2', 's1', 'vt2', 'bs1', 'bs2', 'bs1'],
        ['eq2', 's2', 's2', 's3', 'vt2', 'bs2', 'bs2', 'bs3'],
        ['triH', 's3', 's3', 's2', 'vt3', 'bs3', 'bs3', 'bs2'],
      ];
      return fillFromPools(
        ['sp', 'dot', 'tild', 's1', 'bs1', 'eq2', 's2', 'tri', 'triH', 's3'].map(tp),
        binTiers.map((row) => row.map(tp))
      );
    }
    // Fallback: strokes (never reached for known canonical IDs)
    return null;
  }

  function laPackRowSpans(glyphBottomUp) {
    const spans = [];
    for (let y = 0; y < LA_CELL_H; y++) {
      const topY = LA_CELL_H - 1 - y;
      const row = glyphBottomUp[y];
      let x = 0;
      while (x < LA_CELL_W) {
        if (row.charCodeAt(x) === 35) {
          const sx = x;
          while (x < LA_CELL_W && row.charCodeAt(x) === 35) x++;
          spans.push([sx, topY, x - sx]);
        } else {
          x++;
        }
      }
    }
    return spans;
  }

  function resolveElementSpectrum(themeId) {
    const entry = LA_THEMES[normalizeGraphBgTheme(themeId)] || LA_THEMES.krypton;
    if (!entry.colors) return null;
    const live = entry.elKey && N.fmt?.ELEMENT_PLASMA?.[entry.elKey]?.colors;
    const cols = Array.isArray(live) && live.length >= 3 ? live : entry.colors;
    return [
      parseCssRgb(cols[0], [0.204, 0.827, 0.6]),
      parseCssRgb(cols[1], [0.753, 0.518, 0.988]),
      parseCssRgb(cols[2], [0.941, 0.992, 0.957]),
    ];
  }

  function laStrokeGlyph(theta, halfLen, halfThick) {
    const rows = [];
    const dx = Math.cos(theta);
    const dy = Math.sin(theta);
    const cx = 1.5;
    const cy = 3.5;
    for (let y = 0; y < LA_CELL_H; y++) {
      let row = '';
      for (let x = 0; x < LA_CELL_W; x++) {
        if (x === LA_CELL_W - 1 || y === 0) {
          row += '.';
          continue;
        }
        let hit = 0;
        for (let sy = 0; sy < 4; sy++) {
          const py = y + (sy + 0.5) * 0.25 - cy;
          for (let sx = 0; sx < 4; sx++) {
            const px = x + (sx + 0.5) * 0.25 - cx;
            const along = px * dx + py * dy;
            const across = Math.abs(-px * dy + py * dx);
            if (across <= halfThick && Math.abs(along) <= halfLen) hit++;
          }
        }
        row += hit >= 5 ? '#' : '.';
      }
      rows.push(row);
    }
    return rows;
  }

  function laLitCount(rows) {
    let n = 0;
    for (let y = 0; y < rows.length; y++) {
      const r = rows[y];
      for (let x = 0; x < r.length; x++) if (r.charCodeAt(x) === 35) n++;
    }
    return n;
  }

  function laFitStroke(theta, halfLen, target) {
    let best = null;
    let bestCost = Infinity;
    for (let hl = 1.0; hl <= 4.3; hl += 0.25) {
      const maxHt = hl * 0.52;
      for (let ht = 0.2; ht <= maxHt; ht += 0.08) {
        const g = laStrokeGlyph(theta, hl, ht);
        const cost = Math.abs(laLitCount(g) - target) * 10 + Math.abs(hl - halfLen) + ht * 0.12;
        if (cost < bestCost) {
          best = g;
          bestCost = cost;
          if (cost < 0.25) return best;
        }
      }
    }
    return best || laStrokeGlyph(theta, halfLen, 0.55);
  }

  function getLivingAsciiAtlas(texture = 'strokes') {
    const normTex = normalizeGraphBgTexture(texture);
    if (cachedLivingAtlases.has(normTex)) return cachedLivingAtlases.get(normTex);
    let glyphs = normTex === 'strokes' ? null : laBuildGlyphRows(normTex);
    if (!glyphs) {
      glyphs = [];
      for (let i = 0; i < LA_RAMP.length; i++) {
        glyphs.push(LA_FONT5X7[LA_RAMP[i]].slice().reverse());
      }
      for (let w = 0; w < LA_WEIGHTS.length; w++) {
        for (let b = 0; b < LA_BINS; b++) {
          glyphs.push(laFitStroke((b / LA_BINS) * Math.PI, LA_WEIGHTS[w][0], LA_WEIGHTS[w][1]));
        }
      }
    }
    const count = glyphs.length;
    const width = LA_CELL_W * count;
    const data = new Uint8Array(width * LA_CELL_H * 4);
    const covers = new Float32Array(count);
    const spans = new Array(count);
    for (let gi = 0; gi < count; gi++) {
      const g = glyphs[gi];
      const cov = Math.max(0.02, laLitCount(g) / (LA_CELL_W * LA_CELL_H));
      covers[gi] = cov;
      spans[gi] = laPackRowSpans(g);
      const covByte = Math.max(1, Math.min(255, Math.round(cov * 255)));
      for (let y = 0; y < LA_CELL_H; y++) {
        const row = g[y];
        for (let x = 0; x < LA_CELL_W; x++) {
          const o = (y * width + gi * LA_CELL_W + x) * 4;
          const lit = row.charCodeAt(x) === 35 ? 255 : 0;
          data[o] = lit;
          data[o + 1] = covByte;
          data[o + 2] = 0;
          data[o + 3] = 255;
        }
      }
    }
    const atlas = { texture: normTex, data, width, height: LA_CELL_H, count, strokes: LA_RAMP.length, glyphs, covers, spans };
    cachedLivingAtlases.set(normTex, atlas);
    return atlas;
  }

  function getGraphBgTexture() {
    if (N.livingGrid && typeof N.livingGrid.getTexture === 'function') {
      return N.livingGrid.getTexture();
    }
    const storeTex = N.store?.getState?.()?.prefs?.graphBgTexture;
    if (storeTex) return normalizeGraphBgTexture(storeTex);
    return currentGraphBgTexture;
  }

  function setGraphBgTexture(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    currentGraphBgTexture = next;
    try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
    if (N.livingGrid && typeof N.livingGrid.setTexture === 'function') {
      return N.livingGrid.setTexture(next, opts);
    }
    if (typeof document !== 'undefined' && typeof document.querySelectorAll === 'function') {
      document.querySelectorAll('[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]').forEach((btn) => {
        const raw = btn.getAttribute('data-pref-graph-tex')
          || btn.getAttribute('data-pref-graph-texture')
          || btn.getAttribute('data-pref-graph-bg-texture');
        const isOn = normalizeGraphBgTexture(raw) === next;
        btn.classList.toggle('active', isOn);
        btn.setAttribute('aria-pressed', String(isOn));
      });
    }
    if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: next }, { fromServer: false }));
    }
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
    }
    return next;
  }

  function parseCssRgb(str, fallback) {
    if (!str || typeof str !== 'string') return fallback;
    const s = str.trim();
    if (s.startsWith('#')) {
      const hex = s.slice(1);
      if (hex.length === 3) {
        return [parseInt(hex[0] + hex[0], 16) / 255, parseInt(hex[1] + hex[1], 16) / 255, parseInt(hex[2] + hex[2], 16) / 255];
      }
      if (hex.length >= 6) {
        return [parseInt(hex.slice(0, 2), 16) / 255, parseInt(hex.slice(2, 4), 16) / 255, parseInt(hex.slice(4, 6), 16) / 255];
      }
    }
    const m = s.match(/rgba?\(\s*([0-9.]+)[,\s]+([0-9.]+)[,\s]+([0-9.]+)/i);
    if (m) return [Number(m[1]) / 255, Number(m[2]) / 255, Number(m[3]) / 255];
    return fallback;
  }

  function resolveThemeRgb(el, varName, fallback) {
    try {
      if (typeof root.getComputedStyle !== 'function' || !el) return fallback;
      const probe = el._laProbe || (() => {
        const d = document.createElement('span');
        d.style.cssText = 'position:absolute;width:0;height:0;visibility:hidden;pointer-events:none;';
        el.appendChild(d);
        el._laProbe = d;
        return d;
      })();
      probe.style.color = `var(${varName})`;
      const col = root.getComputedStyle(probe).color;
      return parseCssRgb(col, fallback);
    } catch (_) {
      return fallback;
    }
  }

  const LA_VERT_SRC = `
    attribute vec2 aPos;
    void main() {
      gl_Position = vec4(aPos, 0.0, 1.0);
    }
  `;

  const LA_FRAG_SRC = `
    precision highp float;
    uniform sampler2D uAtlas;
    uniform vec2 uRes;
    uniform vec2 uOrigin;
    uniform vec2 uWind;
    uniform float uDpr;
    uniform float uZoom;
    uniform float uTime;
    uniform float uLight;
    uniform float uCalm;
    uniform float uBrightness;
    uniform vec3 uBaseBg;
    uniform vec3 uAccent;
    uniform vec3 uOkHue;
    uniform vec3 uPriCol;
    uniform vec3 uSecCol;
    uniform vec3 uCoreCol;
    uniform vec4 uMouse;
    uniform float uMouseEnergy;
    uniform vec4 uPulse;
    uniform vec4 uNodes[12];

    const float PI = 3.14159265359;
    const float TAU = 6.28318530718;

    float hash(vec2 p) {
      p = fract(p * vec2(123.34, 456.21));
      p += dot(p, p + 45.32);
      return fract(p.x * p.y);
    }

    float vnoise(vec2 p) {
      vec2 i = floor(p);
      vec2 f = fract(p);
      vec2 u = f * f * (3.0 - 2.0 * f);
      return mix(
        mix(hash(i), hash(i + vec2(1.0, 0.0)), u.x),
        mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), u.x),
        u.y
      );
    }

    float fbm(vec2 p) {
      float s = 0.0;
      float a = 0.5;
      for (int i = 0; i < 4; i++) {
        s += a * vnoise(p);
        p = p * 2.02 + vec2(17.1, 31.7);
        a *= 0.5;
      }
      return s / 0.9375;
    }

    float luma(vec3 c) {
      return dot(c, vec3(0.2126, 0.7152, 0.0722));
    }

    void main() {
      // Top-down CSS coordinates for crisp cell locking to graph viewport
      vec2 fragTopPx = vec2(gl_FragCoord.x, uRes.y - gl_FragCoord.y);
      float z = clamp(uZoom, 0.65, 2.0);
      // Crisp 5x7 pitch that zooms smoothly with the graph (revealing strokes up close)
      float dotPx = max(1.0, floor(uDpr * (1.28 * z) + 0.42));
      vec2 cellPx = vec2(5.0, 7.0) * dotPx;

      // Anchor cell grid to graph world origin so panning moves the meadow 1:1
      vec2 originPx = uOrigin * uDpr;
      vec2 relPx = fragTopPx - originPx;
      vec2 cellId = floor(relPx / cellPx);
      vec2 localTop = fract(relPx / cellPx);
      // Flip Y inside cell so atlas row 0 is bottom (matching living-ascii theta convention)
      vec2 local = vec2(localTop.x, 1.0 - localTop.y);

      vec2 cellCenterPx = (cellId + 0.5) * cellPx + originPx;
      vec2 screenCss = cellCenterPx / max(uDpr, 1.0);
      vec2 worldCss = (screenCss - uOrigin) / z;

      // Isotropic wave coordinate (~460px macro scale)
      vec2 q = worldCss / 460.0;
      vec2 perpW = vec2(-uWind.y, uWind.x);
      vec2 rq = vec2(dot(q, uWind), dot(q, perpW));

      // School-of-fish wind physics (living-ascii inspired)
      float speed = mix(0.20, 0.135, uCalm);
      float t = uTime * speed;
      float sub = fbm(rq * 2.05 - vec2(t * 1.42, 0.0)) * 2.0 - 1.0;
      float lean = 0.28 * sin(t * 2.2) + 0.10 * sin(t * 4.5 + 1.3);
      float gustWave = 0.5 + 0.5 * sin(TAU * 1.38 * rq.x - t * 6.4 + sub * 1.55);
      float gustTex = 0.44 + 0.92 * fbm(rq * 3.35 - vec2(t * 2.25, -t * 0.25));
      float gust = smoothstep(0.22, 0.88, gustWave * gustTex);

      float wave = sin(TAU * (1.22 * rq.x + 0.34 * rq.y) - t * 6.0 + 2.25 * sub);
      float bend = clamp((0.60 * wave + 0.40 * sub + lean) * (0.96 + 0.62 * gust), -1.42, 1.42);
      float windAng = atan(uWind.y, uWind.x);
      float heading = windAng + bend;

      // Interactive pointer breeze wake
      vec2 dM = screenCss - uMouse.xy;
      float distM = length(dM);
      float mInf = uMouseEnergy * exp(-distM * distM / (148.0 * 148.0));
      float velMag = length(uMouse.zw);
      if (mInf > 0.01) {
        vec2 pushDir = velMag > 0.25 ? normalize(uMouse.zw) : (distM > 1.0 ? normalize(dM) : uWind);
        float pushAng = atan(pushDir.y, pushDir.x);
        float da = mod(pushAng - heading + PI, TAU) - PI;
        heading += da * clamp(mInf * 0.88, 0.0, 0.88);
        gust = clamp(gust + mInf * 0.62, 0.0, 1.0);
      }

      // Concentric node click/hover wind ripple
      float pulseBoost = 0.0;
      if (uPulse.w > 0.01) {
        vec2 dP = screenCss - uPulse.xy;
        float distP = length(dP);
        float ring = exp(-pow((distP - uPulse.z) / 46.0, 2.0)) * uPulse.w;
        vec2 radDir = distP > 1.0 ? dP / distP : uWind;
        float radAng = atan(radDir.y, radDir.x);
        float da = mod(radAng - heading + PI, TAU) - PI;
        heading += da * ring * 0.78;
        pulseBoost = ring * 0.72;
      }

      // Live DAG node field emitters
      float nodeEnergy = 0.0;
      vec3 nodeTint = vec3(0.0);
      float nodeTintW = 0.0;
      for (int i = 0; i < 12; i++) {
        vec4 nd = uNodes[i];
        if (nd.z <= 0.5) continue;
        vec2 dv = screenCss - nd.xy;
        float d2 = dot(dv, dv);
        float r2 = nd.z * nd.z;
        float fall = exp(-d2 / max(r2, 1.0));
        if (fall < 0.025) continue;
        float kind = nd.w;
        if (kind > 1.5) {
          float distN = sqrt(d2);
          heading += sin(uTime * 2.4 - distN * 0.036) * 0.44 * fall;
          nodeEnergy += fall * (0.36 + 0.18 * sin(uTime * 2.9 + float(i)));
          nodeTint += uSecCol * fall;
          nodeTintW += fall;
        } else if (kind > 0.5) {
          nodeEnergy += fall * 0.14;
          nodeTint += uOkHue * fall * 0.65;
          nodeTintW += fall * 0.45;
        } else if (kind < -1.5) {
          heading += sin(uTime * 4.0 + float(i)) * 0.28 * fall;
          nodeEnergy += fall * 0.30;
          nodeTint += vec3(0.94, 0.27, 0.27) * fall;
          nodeTintW += fall * 0.85;
        } else if (kind < -0.5) {
          heading += sin(uTime * 2.6 + float(i)) * 0.22 * fall;
          nodeEnergy += fall * 0.22;
          nodeTint += vec3(0.96, 0.62, 0.04) * fall;
          nodeTintW += fall * 0.75;
        }
      }

      // Anisotropic fibrous ridges & tufts (billowing meadow clumps rather than uniform noise)
      vec2 dir = vec2(cos(heading), sin(heading));
      vec2 nrm = vec2(-dir.y, dir.x);
      vec2 advQ = q - uWind * (0.095 * gust + 0.042 * wave) - dir * (0.055 * gust);
      float clumpMacro = fbm(vec2(rq.x * 1.55 - t * 0.34, rq.y * 2.75 + sub * 0.38));
      vec2 fiberUv = vec2(dot(advQ, dir) * 1.65, dot(advQ, nrm) * 5.6);
      float tuftMicro = fbm(fiberUv + vec2(sub * 0.85, -t * 0.52));
      float terrain = smoothstep(0.16, 0.88, mix(clumpMacro, tuftMicro, 0.54));

      // Drifting sun pools + anisotropic school-of-fish glint
      float sunAz = 2.25 + 0.68 * sin(t * 1.1) + 0.16 * sin(t * 2.2 + 1.3);
      float sunEl = 0.78 + 0.22 * sin(t * 1.1 + 2.1);
      vec3 sunDir = normalize(vec3(cos(sunAz), sin(sunAz), sunEl));
      float sunPool = smoothstep(0.26, 0.76, fbm(rq * 1.28 + vec2(0.0, 5.1) - vec2(t * 0.62, 0.0)));
      vec3 T = normalize(vec3(dir, 0.54));
      vec3 H = normalize(sunDir + vec3(0.0, 0.0, 1.0));
      float th = dot(T, H);
      float glint = pow(sqrt(max(0.0, 1.0 - th * th)), 20.0) * (0.32 + 0.68 * sunPool) * (0.32 + 0.68 * gust);

      // Architectural 20px graph grid harmonic
      vec2 gMod = abs(mod(worldCss + 10.0, 20.0) - 10.0);
      float onLine = 1.0 - smoothstep(0.9, 3.4, min(gMod.x, gMod.y));
      float onCross = (1.0 - smoothstep(1.2, 4.0, gMod.x)) * (1.0 - smoothstep(1.2, 4.0, gMod.y));
      float gridCalm = 1.0 - 0.68 * clamp(gust + mInf + pulseBoost, 0.0, 1.0);
      float gridSignal = (onLine * 0.10 + onCross * 0.18) * gridCalm;

      // Combined field intensity [0..1]
      float fieldV = clamp(
        terrain * (0.48 + 0.52 * sunPool)
        + gust * 0.22
        + glint * 0.52
        + pulseBoost * 0.34
        + nodeEnergy * 0.24
        + mInf * 0.22
        + gridSignal * 0.75,
        0.0, 1.0
      );

      // Quantize strand heading into 8 stroke angles (flip Y for bottom-up atlas theta)
      float theta = mod(atan(-dir.y, dir.x), PI);
      float bin = mod(floor(theta / (PI / 8.0) + 0.5), 8.0);

      // Coherence: directional strokes on billowing waves, density ramp in deep calm hollows / grid knots
      float conf = clamp(0.32 + 0.45 * terrain + 0.35 * gust + 0.30 * mInf + 0.25 * pulseBoost - onCross * gridCalm * 0.42, 0.0, 1.0);
      float idx;
      if (conf > 0.34 && fieldV > 0.08) {
        float wIdx = fieldV < 0.26 ? 0.0 : fieldV < 0.50 ? 1.0 : fieldV < 0.74 ? 2.0 : 3.0;
        idx = 10.0 + wIdx * 8.0 + bin;
      } else {
        idx = clamp(floor(pow(fieldV, 1.15) * 10.0), 0.0, 9.0);
      }

      // Single atlas lookup: R = crisp 5x7 stroke mask, G = exact pixel coverage fraction
      vec2 atl = texture2D(uAtlas, vec2((idx + local.x) / 42.0, local.y)).rg;
      float m = atl.r;
      float f = max(atl.g, 0.02);

      // Elemental plasma spectrum grading (exact ELEMENT_PLASMA primary, secondary & hot-core lines)
      float br = clamp(uBrightness, 0.2, 2.0);
      float brHi = max(0.0, br - 1.0);
      vec3 hollowCol;
      vec3 midCol;
      vec3 crestCol;
      vec3 glintCol;
      float sceneMix;
      if (uLight < 0.5) {
        hollowCol = mix(uBaseBg, uPriCol * 0.20, 0.46);
        midCol = mix(uBaseBg, mix(uPriCol, uSecCol, 0.14), 0.56);
        crestCol = mix(uPriCol, uSecCol, 0.26 + 0.18 * sunPool);
        glintCol = mix(uSecCol, uCoreCol, 0.58);
        sceneMix = br <= 1.0 ? (0.76 * br) : mix(0.76, 1.0, brHi);
      } else {
        hollowCol = mix(uBaseBg, uPriCol, 0.06);
        midCol = mix(uPriCol * 0.78, uSecCol * 0.72, 0.16);
        crestCol = mix(uPriCol * 0.62, uSecCol * 0.58, 0.28);
        glintCol = mix(uPriCol, uSecCol, 0.52);
        sceneMix = clamp(0.45 * br, 0.09, 0.92);
      }

      // Blend hollow -> mid -> crest -> anisotropic plasma glint
      vec3 c = mix(hollowCol, midCol, smoothstep(0.05, 0.54, fieldV));
      c = mix(c, crestCol, smoothstep(0.46, 0.92, fieldV));
      c = mix(c, glintCol, clamp(glint * 0.74 + pulseBoost * 0.32 + mInf * 0.22, 0.0, 0.80));

      // Subtle live DAG node energy harmony around active/alert cards
      if (nodeTintW > 0.02) {
        vec3 nCol = nodeTint / max(nodeTintW, 0.001);
        c = mix(c, mix(c, nCol, 0.58), clamp(nodeTintW * 0.28, 0.0, 0.28));
      }

      // Authentic living-ascii per-cell ink vs backdrop glow solve (equalized across angles via coverage f)
      vec3 col;
      if (uLight < 0.5) {
        float l = max(luma(c), 0.001);
        float mx = max(c.r, max(c.g, c.b));
        vec3 hue = c / max(mx, 0.001);
        float target = l * (0.76 + 0.22 * smoothstep(0.14, 0.74, l));
        float boost = mix(2.05, 1.32, smoothstep(0.18, 0.72, l));
        float gv = min(min(0.96, mx * boost), target / max(f * max(luma(hue), 0.02), 0.02));
        vec3 ink = hue * gv;
        float shoulder = smoothstep(0.72, 1.0, gv);
        ink = mix(ink, mix(vec3(luma(ink)), uCoreCol, 0.45), 0.28 * shoulder);
        float lg = luma(ink);
        float b = f < 0.99 ? clamp((target - f * lg) / ((1.0 - f) * l), 0.0, 1.15) : 0.0;
        vec3 litInk = ink * mix(1.0, 1.48, brHi);
        litInk = mix(litInk, mix(vec3(luma(litInk)), uCoreCol, 0.55), 0.22 * brHi * shoulder);
        vec3 rawCell = m > 0.5 ? litInk : mix(uBaseBg, c * b * mix(1.0, 1.42, brHi), mix(0.60, 0.88, brHi));
        col = mix(uBaseBg, rawCell, sceneMix);
      } else {
        vec3 paperTint = mix(uBaseBg, c, 0.16 * (1.0 - f * 0.45) * mix(1.0, 1.25, brHi));
        vec3 strokeInk = mix(uBaseBg, c, clamp((0.46 + 0.54 * fieldV) * mix(1.0, 1.25, brHi), 0.0, 1.0));
        vec3 rawCell = m > 0.5 ? strokeInk : paperTint;
        col = mix(uBaseBg, rawCell, sceneMix);
      }

      // Soft architectural vignette around the graph viewport frame
      vec2 vg = (fragTopPx / max(uRes, vec2(1.0)) - 0.5) * vec2(1.12, 0.92);
      float vig = pow(clamp(dot(vg, vg) * 2.1, 0.0, 1.0), 1.6);
      col = mix(col, uBaseBg, vig * (uLight < 0.5 ? 0.42 : 0.26));

      gl_FragColor = vec4(clamp(col, 0.0, 1.0), 1.0);
    }
  `;

  function compileGlShader(gl, type, src) {
    const sh = gl.createShader(type);
    if (!sh) return null;
    gl.shaderSource(sh, src);
    gl.compileShader(sh);
    if (!gl.getShaderParameter(sh, gl.COMPILE_STATUS)) {
      gl.deleteShader(sh);
      return null;
    }
    return sh;
  }

  function createGlProgram(gl, vsSrc, fsSrc) {
    const vs = compileGlShader(gl, gl.VERTEX_SHADER, vsSrc);
    const fs = compileGlShader(gl, gl.FRAGMENT_SHADER, fsSrc);
    if (!vs || !fs) {
      if (vs) gl.deleteShader(vs);
      if (fs) gl.deleteShader(fs);
      return null;
    }
    const prog = gl.createProgram();
    gl.attachShader(prog, vs);
    gl.attachShader(prog, fs);
    gl.linkProgram(prog);
    gl.deleteShader(vs);
    gl.deleteShader(fs);
    if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) {
      gl.deleteProgram(prog);
      return null;
    }
    return prog;
  }

  function createLivingAsciiGrid(viewport, svg) {
    const noop = {
      syncGraph() {}, syncViewport() {}, onPointerMove() {}, onPointerLeave() {},
      emitPulse() {}, resize() {}, setTheme() {}, getTheme: () => 'off',
      setTexture(tex) {
        const next = normalizeGraphBgTexture(tex);
        currentGraphBgTexture = next;
        try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
        return next;
      },
      getTexture: () => currentGraphBgTexture,
      setBrightness() {}, getBrightness: () => 100, destroy() {},
    };
    if (!HAS_CANVAS || typeof document === 'undefined' || !viewport || !viewport.parentElement) return noop;
    const surface = viewport.parentElement;
    if (typeof surface.insertBefore !== 'function' || typeof surface.getBoundingClientRect !== 'function') return noop;

    // Seed fast zero-flash paint hint from localStorage; authoritative ui_prefs.json loads via /api/prefs
    let theme = 'krypton';
    let texture = currentGraphBgTexture || 'strokes';
    let userSetEpoch = 0;
    let texSetEpoch = 0;
    try {
      const saved = root.localStorage?.getItem(LA_STORAGE_KEY);
      if (saved && LA_THEME_ALIASES[String(saved).trim().toLowerCase()]) {
        theme = normalizeGraphBgTheme(saved);
      }
      const savedTex = root.localStorage?.getItem(LA_TEX_STORAGE_KEY);
      if (savedTex) {
        texture = normalizeGraphBgTexture(savedTex);
        currentGraphBgTexture = texture;
      }
    } catch (_) {}
    const storeTex = N.store?.getState?.()?.prefs?.graphBgTexture;
    if (storeTex) {
      texture = normalizeGraphBgTexture(storeTex);
      currentGraphBgTexture = texture;
    }

    // Create backing canvas positioned cleanly beneath viewport SVG (no graph toolbar controls; settings-only)
    const canvas = document.createElement('canvas');
    canvas.className = 'living-grid-canvas';
    canvas.setAttribute('aria-hidden', 'true');
    surface.insertBefore(canvas, surface.firstChild);

    let activeAtlas = getLivingAsciiAtlas(texture);
    let gl = null;
    let glState = null;
    let ctx2d = null;
    let destroyed = false;
    let rafId = 0;
    let simTime = 4.2;
    let lastTs = 0;
    let last2dTs = 0;
    let cssW = 0;
    let cssH = 0;
    let dpr = 1;

    // Smoothly cross-fading elemental plasma spectrum uniforms
    const initSpec = resolveElementSpectrum(theme === 'off' ? 'krypton' : theme);
    const curPri = [...initSpec[0]];
    const curSec = [...initSpec[1]];
    const curCore = [...initSpec[2]];
    let tgtPri = [...initSpec[0]];
    let tgtSec = [...initSpec[1]];
    let tgtCore = [...initSpec[2]];
    let curBright = getPlasmaBrightnessFactor();
    let tgtBright = curBright;

    // Live synced state
    let originX = 0;
    let originY = 52;
    let zoom = 1;
    let targetWindAng = 0.62;
    let curWindAng = 0.62;
    let calmTarget = 0.35;
    let calmCur = 0.35;
    let mouseX = -9999;
    let mouseY = -9999;
    let mouseVx = 0;
    let mouseVy = 0;
    let mouseEnergy = 0;
    let pulseX = 0;
    let pulseY = 0;
    let pulseR = 0;
    let pulseStrength = 0;
    const nodeUniform = new Float32Array(12 * 4);
    let activeGraphData = { nodes: [], pos: null };

    // Theme cache
    let themeCache = {
      light: false,
      baseBg: [0.082, 0.094, 0.125],
      accent: [0.31, 0.55, 1.0],
      okHue: [0.133, 0.773, 0.369],
    };

    function refreshTheme() {
      const light = isLightMode();
      themeCache = {
        light,
        baseBg: resolveThemeRgb(surface, '--surface-content', light ? [0.965, 0.969, 0.976] : [0.082, 0.094, 0.125]),
        accent: resolveThemeRgb(surface, '--accent-primary', light ? [0.102, 0.451, 0.91] : [0.31, 0.55, 1.0]),
        okHue: resolveThemeRgb(surface, '--stripe-ok', [0.133, 0.773, 0.369]),
      };
    }

    function initWebGL() {
      try {
        const opts = { alpha: false, antialias: false, depth: false, stencil: false, powerPreference: 'low-power', preserveDrawingBuffer: false };
        const ctx = canvas.getContext('webgl', opts) || canvas.getContext('experimental-webgl', opts);
        if (!ctx) return false;
        const prog = createGlProgram(ctx, LA_VERT_SRC, LA_FRAG_SRC);
        if (!prog) return false;
        const buf = ctx.createBuffer();
        ctx.bindBuffer(ctx.ARRAY_BUFFER, buf);
        ctx.bufferData(ctx.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), ctx.STATIC_DRAW);
        const aPos = ctx.getAttribLocation(prog, 'aPos');
        ctx.enableVertexAttribArray(aPos);
        ctx.vertexAttribPointer(aPos, 2, ctx.FLOAT, false, 0, 0);

        const tex = ctx.createTexture();
        ctx.activeTexture(ctx.TEXTURE0);
        ctx.bindTexture(ctx.TEXTURE_2D, tex);
        ctx.pixelStorei(ctx.UNPACK_ALIGNMENT, 1);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MIN_FILTER, ctx.NEAREST);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MAG_FILTER, ctx.NEAREST);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_S, ctx.CLAMP_TO_EDGE);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_T, ctx.CLAMP_TO_EDGE);
        ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, activeAtlas.width, activeAtlas.height, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, activeAtlas.data);

        const u = (name) => ctx.getUniformLocation(prog, name);
        gl = ctx;
        glState = {
          prog, buf, tex, aPos,
          uAtlas: u('uAtlas'), uRes: u('uRes'), uOrigin: u('uOrigin'), uWind: u('uWind'),
          uDpr: u('uDpr'), uZoom: u('uZoom'), uTime: u('uTime'),
          uLight: u('uLight'), uCalm: u('uCalm'), uBrightness: u('uBrightness'), uBaseBg: u('uBaseBg'), uAccent: u('uAccent'),
          uOkHue: u('uOkHue'), uPriCol: u('uPriCol'), uSecCol: u('uSecCol'), uCoreCol: u('uCoreCol'),
          uMouse: u('uMouse'), uMouseEnergy: u('uMouseEnergy'), uPulse: u('uPulse'), uNodes: u('uNodes'),
        };
        return true;
      } catch (_) {
        gl = null;
        glState = null;
        return false;
      }
    }

    function initCanvas2D() {
      if (gl) return false;
      try {
        ctx2d = canvas.getContext('2d');
        return Boolean(ctx2d);
      } catch (_) {
        ctx2d = null;
        return false;
      }
    }

    const hasRenderer = initWebGL() || initCanvas2D();

    function syncOriginAndNodes() {
      const sr = surface.getBoundingClientRect();
      if (svg && typeof svg.getBoundingClientRect === 'function' && !svg.classList.contains('hidden')) {
        const vr = svg.getBoundingClientRect();
        originX = vr.left - sr.left;
        originY = vr.top - sr.top;
      } else {
        originX = -viewport.scrollLeft;
        originY = 52 - viewport.scrollTop;
      }
      nodeUniform.fill(0);
      const { nodes, pos } = activeGraphData;
      if (!nodes || !nodes.length || !pos) return;
      const prio = { running: 5, failed: 4, blocked: 3, waiting: 2, ok: 1 };
      const ranked = [];
      for (let i = 0; i < nodes.length; i++) {
        const n = nodes[i];
        const b = pos.get(n.key);
        if (!b) continue;
        const p = prio[n.bucket] || 0;
        if (p <= 0) continue;
        const cx = originX + (b.x + b.w * 0.5) * zoom;
        const cy = originY + (b.y + b.h * 0.5) * zoom;
        if (cx < -220 || cy < -220 || cx > (cssW || 1200) + 220 || cy > (cssH || 900) + 220) continue;
        ranked.push({ p, n, cx, cy, rad: Math.max(90, Math.min(185, Math.max(b.w, b.h) * 0.82 * zoom)) });
      }
      ranked.sort((a, b) => b.p - a.p);
      const count = Math.min(12, ranked.length);
      for (let i = 0; i < count; i++) {
        const r = ranked[i];
        const k = r.n.bucket === 'running' ? 2.0 : r.n.bucket === 'ok' ? 1.0 : r.n.bucket === 'failed' ? -2.0 : -1.0;
        nodeUniform[i * 4] = r.cx;
        nodeUniform[i * 4 + 1] = r.cy;
        nodeUniform[i * 4 + 2] = r.rad;
        nodeUniform[i * 4 + 3] = k;
      }
    }

    function resize() {
      if (destroyed) return;
      const r = surface.getBoundingClientRect();
      const w = Math.floor(r.width || surface.clientWidth || 0);
      const h = Math.floor(r.height || surface.clientHeight || 0);
      if (w < 8 || h < 8) return;
      const nextDpr = Math.min(root.devicePixelRatio || 1, 2);
      const pw = Math.max(1, Math.round(w * nextDpr));
      const ph = Math.max(1, Math.round(h * nextDpr));
      if (w !== cssW || h !== cssH || nextDpr !== dpr || canvas.width !== pw || canvas.height !== ph) {
        cssW = w;
        cssH = h;
        dpr = nextDpr;
        canvas.width = pw;
        canvas.height = ph;
        if (gl) gl.viewport(0, 0, pw, ph);
      }
      syncOriginAndNodes();
      if (theme !== 'off') drawFrame();
    }

    function isSurfaceVisible() {
      if (destroyed || theme === 'off' || !hasRenderer || document.hidden || !canvas.isConnected) return false;
      if (typeof surface.closest === 'function' && surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden')) return false;
      return cssW > 8 && cssH > 8;
    }

    function drawWebGL() {
      if (!gl || !glState || theme === 'off') return;
      gl.useProgram(glState.prog);
      gl.activeTexture(gl.TEXTURE0);
      gl.bindTexture(gl.TEXTURE_2D, glState.tex);
      gl.uniform1i(glState.uAtlas, 0);
      gl.uniform2f(glState.uRes, canvas.width, canvas.height);
      gl.uniform2f(glState.uOrigin, originX, originY);
      gl.uniform2f(glState.uWind, Math.cos(curWindAng), Math.sin(curWindAng));
      gl.uniform1f(glState.uDpr, dpr);
      gl.uniform1f(glState.uZoom, zoom);
      gl.uniform1f(glState.uTime, simTime);
      gl.uniform1f(glState.uLight, themeCache.light ? 1.0 : 0.0);
      gl.uniform1f(glState.uCalm, calmCur);
      gl.uniform1f(glState.uBrightness, curBright);
      gl.uniform3fv(glState.uBaseBg, themeCache.baseBg);
      gl.uniform3fv(glState.uAccent, themeCache.accent);
      gl.uniform3fv(glState.uOkHue, themeCache.okHue);
      gl.uniform3fv(glState.uPriCol, curPri);
      gl.uniform3fv(glState.uSecCol, curSec);
      gl.uniform3fv(glState.uCoreCol, curCore);
      gl.uniform4f(glState.uMouse, mouseX, mouseY, mouseVx, mouseVy);
      gl.uniform1f(glState.uMouseEnergy, mouseEnergy);
      gl.uniform4f(glState.uPulse, pulseX, pulseY, pulseR, pulseStrength);
      gl.uniform4fv(glState.uNodes, nodeUniform);
      gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
    }

    function drawCanvas2D() {
      if (!ctx2d || cssW < 8 || cssH < 8 || theme === 'off') return;
      const [br, bg, bb] = themeCache.baseBg;
      ctx2d.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx2d.fillStyle = `rgb(${Math.round(br * 255)},${Math.round(bg * 255)},${Math.round(bb * 255)})`;
      ctx2d.fillRect(0, 0, cssW, cssH);
      const stepX = Math.max(9, Math.round(11 * zoom));
      const stepY = Math.max(12, Math.round(15 * zoom));
      const wx = Math.cos(curWindAng);
      const wy = Math.sin(curWindAng);
      const t = simTime * 0.18;
      const light = themeCache.light;
      ctx2d.lineCap = 'round';
      for (let y = (originY % stepY) - stepY; y < cssH + stepY; y += stepY) {
        for (let x = (originX % stepX) - stepX; x < cssW + stepX; x += stepX) {
          const qx = (x - originX) / (440 * zoom);
          const qy = (y - originY) / (440 * zoom);
          const rqx = qx * wx + qy * wy;
          const rqy = -qx * wy + qy * wx;
          const sub = Math.sin(rqx * 6.2 - t * 2.1) * Math.cos(rqy * 5.4 + t * 0.9);
          const wave = Math.sin(6.283 * (1.2 * rqx + 0.32 * rqy) - t * 6.0 + 1.8 * sub);
          const gust = 0.5 + 0.5 * Math.sin(6.283 * 1.4 * rqx - t * 6.4 + sub);
          let ang = curWindAng + (0.6 * wave + 0.35 * sub) * (0.9 + 0.5 * gust);
          const dxm = x - mouseX;
          const dym = y - mouseY;
          const dm = Math.hypot(dxm, dym);
          const mInf = mouseEnergy * Math.exp(-(dm * dm) / (145 * 145));
          if (mInf > 0.02) ang += mInf * 0.85;
          const v = Math.max(0.08, Math.min(1, 0.35 + 0.42 * (0.5 + 0.5 * wave) + 0.25 * gust + 0.3 * mInf));
          const len = (2.2 + v * 3.6) * zoom;
          const dx = Math.cos(ang) * len;
          const dy = Math.sin(ang) * len;
          const mixS = Math.min(1, v * 0.55);
          const brGain = curBright > 1 ? (1 + (curBright - 1) * 0.38) : 1;
          const cr = Math.min(255, Math.round(((curPri[0] * (1 - mixS) + curSec[0] * mixS) * (light ? 0.72 : 1) * brGain) * 255));
          const cg = Math.min(255, Math.round(((curPri[1] * (1 - mixS) + curSec[1] * mixS) * (light ? 0.72 : 1) * brGain) * 255));
          const cb = Math.min(255, Math.round(((curPri[2] * (1 - mixS) + curSec[2] * mixS) * (light ? 0.72 : 1) * brGain) * 255));
          const baseAlpha = light ? (0.14 + 0.32 * v) : (0.18 + 0.46 * v);
          const alpha = Math.max(0.03, Math.min(1, baseAlpha * curBright)).toFixed(2);
          const colCss = `rgba(${cr},${cg},${cb},${alpha})`;
          if (texture === 'strokes' || !activeAtlas?.spans) {
            ctx2d.strokeStyle = colCss;
            ctx2d.lineWidth = Math.max(1, (0.9 + v * 1.1) * zoom);
            ctx2d.beginPath();
            ctx2d.moveTo(x - dx, y - dy);
            ctx2d.lineTo(x + dx, y + dy);
            ctx2d.stroke();
          } else {
            const theta = ((Math.atan2(-Math.sin(ang), Math.cos(ang)) % Math.PI) + Math.PI) % Math.PI;
            const bin = Math.floor(theta / (Math.PI / LA_BINS) + 0.5) % LA_BINS;
            const idx = v > 0.14
              ? (LA_RAMP.length + (v < 0.28 ? 0 : v < 0.50 ? 1 : v < 0.74 ? 2 : 3) * LA_BINS + bin)
              : Math.min(LA_RAMP.length - 1, Math.max(0, Math.floor(v * LA_RAMP.length)));
            const glyphSpans = activeAtlas.spans[idx];
            if (!glyphSpans || !glyphSpans.length) continue;
            const dot = Math.max(1, 1.15 * zoom);
            const bx = x - (LA_CELL_W * dot) * 0.5;
            const by = y - (LA_CELL_H * dot) * 0.5;
            ctx2d.fillStyle = colCss;
            for (let si = 0; si < glyphSpans.length; si++) {
              const sp = glyphSpans[si];
              ctx2d.fillRect(bx + sp[0] * dot, by + sp[1] * dot, sp[2] * dot, dot);
            }
          }
        }
      }
    }

    function drawFrame() {
      if (destroyed || theme === 'off' || !hasRenderer || cssW < 8 || cssH < 8) return;
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
    }

    function stopLoop() {
      if (rafId && typeof root.cancelAnimationFrame === 'function') {
        root.cancelAnimationFrame(rafId);
      }
      rafId = 0;
    }

    function tick(now) {
      rafId = 0;
      if (!isSurfaceVisible()) return;
      const ts = typeof now === 'number' ? now : (typeof performance !== 'undefined' ? performance.now() : Date.now());
      const dt = lastTs ? Math.min(0.05, Math.max(0.001, (ts - lastTs) / 1000)) : 0.016;
      lastTs = ts;
      simTime += dt;
      curWindAng += (targetWindAng - curWindAng) * Math.min(1, dt * 2.4);
      calmCur += (calmTarget - calmCur) * Math.min(1, dt * 1.8);
      const colLerp = Math.min(1, dt * 5.8);
      for (let i = 0; i < 3; i++) {
        curPri[i] += (tgtPri[i] - curPri[i]) * colLerp;
        curSec[i] += (tgtSec[i] - curSec[i]) * colLerp;
        curCore[i] += (tgtCore[i] - curCore[i]) * colLerp;
      }
      curBright += (tgtBright - curBright) * Math.min(1, dt * 14);
      mouseEnergy = Math.max(0, mouseEnergy - dt * 1.35);
      mouseVx *= Math.pow(0.08, dt);
      mouseVy *= Math.pow(0.08, dt);
      if (pulseStrength > 0.005) {
        pulseR += dt * 360;
        pulseStrength = Math.max(0, pulseStrength - dt * 0.92);
      } else {
        pulseStrength = 0;
      }
      if (!gl) {
        if (ts - last2dTs >= 40) {
          last2dTs = ts;
          drawCanvas2D();
        }
      } else {
        drawWebGL();
      }
      if (!prefersReducedMotion() && isSurfaceVisible() && typeof root.requestAnimationFrame === 'function') {
        rafId = root.requestAnimationFrame(tick);
      }
    }

    function schedule() {
      if (rafId || !isSurfaceVisible()) return;
      if (prefersReducedMotion()) {
        for (let i = 0; i < 3; i++) {
          curPri[i] = tgtPri[i];
          curSec[i] = tgtSec[i];
          curCore[i] = tgtCore[i];
        }
        curBright = tgtBright;
        drawFrame();
        return;
      }
      if (typeof root.requestAnimationFrame !== 'function') return;
      lastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
      rafId = root.requestAnimationFrame(tick);
    }

    function syncSettingsButtons(activeTheme) {
      if (typeof document.querySelectorAll !== 'function') return;
      document.querySelectorAll('[data-pref-graph-bg]').forEach((btn) => {
        const isOn = normalizeGraphBgTheme(btn.getAttribute('data-pref-graph-bg')) === activeTheme;
        btn.classList.toggle('active', isOn);
        btn.setAttribute('aria-pressed', String(isOn));
      });
    }

    function syncTextureButtons(activeTexture) {
      if (typeof document.querySelectorAll !== 'function') return;
      document.querySelectorAll('[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]').forEach((btn) => {
        const raw = btn.getAttribute('data-pref-graph-tex')
          || btn.getAttribute('data-pref-graph-texture')
          || btn.getAttribute('data-pref-graph-bg-texture');
        const isOn = normalizeGraphBgTexture(raw) === activeTexture;
        btn.classList.toggle('active', isOn);
        btn.setAttribute('aria-pressed', String(isOn));
      });
    }

    function applyThemeVisuals(instant = false) {
      surface.setAttribute('data-living-grid', theme);
      surface.setAttribute('data-living-texture', texture);
      canvas.style.display = theme === 'off' || !hasRenderer ? 'none' : '';
      syncSettingsButtons(theme);
      syncTextureButtons(texture);
      N.ui?.setPlasmaSliderHue?.(theme);
      const spec = resolveElementSpectrum(theme);
      if (spec) {
        tgtPri = [...spec[0]];
        tgtSec = [...spec[1]];
        tgtCore = [...spec[2]];
        if (instant || prefersReducedMotion()) {
          for (let i = 0; i < 3; i++) {
            curPri[i] = tgtPri[i];
            curSec[i] = tgtSec[i];
            curCore[i] = tgtCore[i];
          }
        }
      }
    }

    let bc = null;
    let texBc = null;
    try {
      if (typeof root.BroadcastChannel === 'function') {
        bc = new root.BroadcastChannel(LA_CHANNEL_NAME);
        bc.onmessage = (ev) => {
          const incoming = ev?.data?.graph_bg_theme;
          if (incoming) setTheme(incoming, { persist: false, fromServer: true, broadcast: false });
        };
        texBc = new root.BroadcastChannel(LA_TEX_CHANNEL_NAME);
        texBc.onmessage = (ev) => {
          const incomingTex = ev?.data?.graph_bg_texture;
          if (incomingTex) setTexture(incomingTex, { persist: false, fromServer: true, broadcast: false });
        };
      }
    } catch (_) {}

    function setTexture(nextTex, opts = {}) {
      const next = normalizeGraphBgTexture(nextTex);
      const changed = next !== texture || activeAtlas?.texture !== next;
      if (!opts.fromServer) texSetEpoch += 1;
      texture = next;
      currentGraphBgTexture = next;
      try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
      const nextAtlas = getLivingAsciiAtlas(next);
      activeAtlas = nextAtlas;
      surface.setAttribute('data-living-texture', next);
      syncTextureButtons(next);
      if (gl && glState?.tex && changed) {
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, nextAtlas.width, nextAtlas.height, 0, gl.RGBA, gl.UNSIGNED_BYTE, nextAtlas.data);
      }
      if (theme !== 'off') {
        drawFrame();
        schedule();
      }
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
      }
      if (opts.broadcast !== false && texBc) {
        try { texBc.postMessage({ graph_bg_texture: next }); } catch (_) {}
      }
      return next;
    }

    function setTheme(nextTheme, opts = {}) {
      const next = normalizeGraphBgTheme(nextTheme);
      const wasOff = theme === 'off';
      if (!opts.fromServer) userSetEpoch += 1;
      theme = next;
      try { root.localStorage?.setItem(LA_STORAGE_KEY, next); } catch (_) {}
      applyThemeVisuals(Boolean(opts.instant || wasOff));
      if (theme === 'off') {
        stopLoop();
      } else {
        refreshTheme();
        resize();
        drawFrame();
        schedule();
      }
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphBgTheme: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_theme: next })).catch(() => {});
      }
      if (opts.broadcast !== false && bc) {
        try { bc.postMessage({ graph_bg_theme: next }); } catch (_) {}
      }
      return next;
    }

    function setBrightness(pct, opts = {}) {
      const n = Number(pct);
      const next = Number.isFinite(n) && n > 0 ? Math.max(0.2, Math.min(2.0, n / 100)) : 1;
      tgtBright = next;
      if (opts.instant || prefersReducedMotion()) curBright = next;
      if (theme !== 'off') {
        drawFrame();
        schedule();
      }
      return Math.round(next * 100);
    }

    function bindSettingsControls() {
      if (typeof document.querySelectorAll !== 'function') return;
      document.querySelectorAll('[data-pref-graph-bg]').forEach((btn) => {
        if (btn.dataset.prefGraphBgBound === '1') return;
        btn.dataset.prefGraphBgBound = '1';
        btn.addEventListener('click', (e) => {
          e.stopPropagation();
          setTheme(btn.getAttribute('data-pref-graph-bg'), { persist: true });
        });
      });
      document.querySelectorAll('[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]').forEach((btn) => {
        if (btn.dataset.prefGraphTexBound === '1') return;
        btn.dataset.prefGraphTexBound = '1';
        btn.addEventListener('click', (e) => {
          e.stopPropagation();
          const raw = btn.getAttribute('data-pref-graph-tex')
            || btn.getAttribute('data-pref-graph-texture')
            || btn.getAttribute('data-pref-graph-bg-texture');
          setTexture(raw, { persist: true });
        });
      });
      syncSettingsButtons(theme);
      syncTextureButtons(texture);
    }

    function hydrateFromServerPrefs(instant = false) {
      if (!N.api?.getPrefs) return;
      const epochAtReq = userSetEpoch;
      const texEpochAtReq = texSetEpoch;
      Promise.resolve(N.api.getPrefs())
        .then((d) => {
          if (destroyed || !d || typeof d !== 'object') return;
          if (epochAtReq === userSetEpoch) {
            const raw = d.graph_bg_theme ?? d.graphBgTheme;
            if (raw && LA_THEME_ALIASES[String(raw).trim().toLowerCase()]) {
              setTheme(raw, { persist: false, fromServer: true, broadcast: false, instant });
            }
          }
          if (texEpochAtReq === texSetEpoch) {
            const rawTex = d.graph_bg_texture ?? d.graphBgTexture;
            if (rawTex) {
              setTexture(rawTex, { persist: false, fromServer: true, broadcast: false });
            }
          }
        })
        .catch(() => {});
    }

    // Handle WebGL context loss/restore cleanly
    canvas.addEventListener('webglcontextlost', (e) => {
      e.preventDefault();
      stopLoop();
      gl = null;
      glState = null;
      if (initCanvas2D()) schedule();
    });
    canvas.addEventListener('webglcontextrestored', () => {
      ctx2d = null;
      if (initWebGL()) {
        resize();
        schedule();
      }
    });

    // Observe surface resizes, theme mutations, and tab visibility
    let ro = null;
    if (typeof root.ResizeObserver === 'function') {
      ro = new root.ResizeObserver(() => {
        resize();
        schedule();
      });
      ro.observe(surface);
    }
    let mo = null;
    if (typeof root.MutationObserver === 'function' && document.documentElement) {
      mo = new root.MutationObserver(() => {
        refreshTheme();
        if (theme !== 'off') drawFrame();
      });
      mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class', 'style'] });
    }
    const onVis = () => {
      if (document.hidden) stopLoop();
      else {
        refreshTheme();
        resize();
        schedule();
        hydrateFromServerPrefs(false);
      }
    };
    const onFocus = () => {
      if (!document.hidden) hydrateFromServerPrefs(false);
    };
    document.addEventListener('visibilitychange', onVis);
    if (typeof root.addEventListener === 'function') root.addEventListener('focus', onFocus);

    let subtabMo = null;
    const subtabPanel = typeof surface.closest === 'function' ? surface.closest('.subtab-panel') : null;
    if (subtabPanel && typeof root.MutationObserver === 'function') {
      subtabMo = new root.MutationObserver(() => {
        if (subtabPanel.classList.contains('active')) {
          resize();
          schedule();
        } else {
          stopLoop();
        }
      });
      subtabMo.observe(subtabPanel, { attributes: true, attributeFilter: ['class'] });
    }

    refreshTheme();
    bindSettingsControls();
    applyThemeVisuals(true);
    resize();
    schedule();
    hydrateFromServerPrefs(true);

    const api = {
      syncGraph({ orientation: orient, zoom: z, nodes, pos }) {
        zoom = Math.max(0.65, Math.min(2.0, Number(z) || 1));
        targetWindAng = orient === 'LR' ? 0.24 : 0.62;
        activeGraphData = { nodes: nodes || [], pos: pos || null };
        const hasRunning = Boolean(nodes && nodes.some((n) => n.bucket === 'running'));
        const allDone = Boolean(nodes && nodes.length > 0 && nodes.every((n) => n.bucket === 'ok' || isGhostBucket(n.bucket)));
        calmTarget = hasRunning ? 0.08 : (allDone ? 0.82 : 0.35);
        syncOriginAndNodes();
        if (theme !== 'off') {
          if (cssW < 8 || cssH < 8) resize();
          drawFrame();
          schedule();
        }
      },
      syncViewport(nextZoom) {
        if (typeof nextZoom === 'number' && nextZoom > 0) zoom = nextZoom;
        syncOriginAndNodes();
        if (theme !== 'off' && prefersReducedMotion()) drawFrame();
      },
      onPointerMove(clientX, clientY) {
        if (theme === 'off' || !hasRenderer) return;
        const sr = surface.getBoundingClientRect();
        const nx = clientX - sr.left;
        const ny = clientY - sr.top;
        if (mouseX > -5000) {
          mouseVx = Math.max(-28, Math.min(28, (nx - mouseX) * 0.55 + mouseVx * 0.45));
          mouseVy = Math.max(-28, Math.min(28, (ny - mouseY) * 0.55 + mouseVy * 0.45));
        }
        mouseX = nx;
        mouseY = ny;
        mouseEnergy = Math.min(1.0, mouseEnergy + 0.36);
        schedule();
      },
      onPointerLeave() {
        mouseEnergy *= 0.4;
      },
      emitPulse(clientOrBoxX, clientOrBoxY, strength = 0.85, isSurfaceCoords = false) {
        if (theme === 'off' || !hasRenderer) return;
        if (isSurfaceCoords) {
          pulseX = clientOrBoxX;
          pulseY = clientOrBoxY;
        } else {
          const sr = surface.getBoundingClientRect();
          pulseX = clientOrBoxX - sr.left;
          pulseY = clientOrBoxY - sr.top;
        }
        pulseR = 12;
        pulseStrength = Math.min(1.0, Math.max(0.2, strength));
        schedule();
      },
      resize,
      setTheme,
      getTheme: () => theme,
      setTexture,
      getTexture: () => texture,
      setBrightness,
      getBrightness: () => Math.round(tgtBright * 100),
      hydrateFromServerPrefs,
      destroy() {
        destroyed = true;
        stopLoop();
        ro?.disconnect();
        mo?.disconnect();
        subtabMo?.disconnect();
        try { bc?.close(); } catch (_) {}
        try { texBc?.close(); } catch (_) {}
        document.removeEventListener('visibilitychange', onVis);
        if (typeof root.removeEventListener === 'function') root.removeEventListener('focus', onFocus);
        canvas.remove();
      },
    };
    N.livingGrid = api;
    return api;
  }

  function createGraphController({
    svg, viewport, emptyEl, controlsEl, legendEl, prefix, onSelect, onOpenChat, onOpenSubSwarm, onToggleSubSwarm, onToggleFoldedDone,
  }) {
    ensureGraphHoverStyles();
    const markerId = `${prefix}-arrow`;
    const expandedClusters = new Set();
    const [nodeEls, dockEls, edgeEls, prevBuckets, echoTimers] = [new Map(), new Map(), new Map(), new Map(), new Map()];
    let rawModel = null;
    let viewModel = { nodes: [], edges: [] };
    let layout = { layers: [], pos: new Map(), contentW: 320, contentH: 156 };
    let currentGraphId = '';
    let topoSig = '';
    let orientation = 'TD';
    let manualOrientation = null;
    let selectedKey = null;
    let focusedKey = null;
    let hoveredHoverKey = '';
    let [hoveredNodeEl, hoveredDockEl, hoveredEdgeEl, hoveredEdgeLabelEl] = [null, null, null, null];
    let viewH = 240;
    let containerW = 360;
    let vp = { tx: 0, ty: 0, k: 1, autoFitK: 1, userControlled: false, followActive: false };
    let lastUiScale = '';
    let lastPrefOrientation = '';
    let syncingScroll = false;
    let coalesceTimer = null;
    let pendingRaw = null;
    let legendItems = [];

    svg.innerHTML = '';
    const defs = addSvg(svg, 'defs', {});
    const marker = addSvg(defs, 'marker', {
      id: markerId, viewBox: '0 0 8 8', refX: 7, refY: 4, markerWidth: 5.5, markerHeight: 5.5, orient: 'auto', markerUnits: 'userSpaceOnUse',
    });
    addSvg(marker, 'path', { d: 'M 0.5 1 L 7.2 4 L 0.5 7 z', fill: 'color-mix(in srgb, var(--ink-muted, #9aa0a6) 62%, var(--line, #2a303d))' });
    const vpGroup = addSvg(svg, 'g', { class: 'g-viewport' });
    const [edgesLayer, docksLayer, nodesLayer, labelsLayer] = ['g-edges', 'g-docks', 'g-nodes', 'g-edge-labels']
      .map((c) => addSvg(vpGroup, 'g', { class: c }));
    const livingGrid = createLivingAsciiGrid(viewport, svg);

    const setScroll = (l, t) => {
      syncingScroll = true;
      viewport.scrollLeft = Math.max(0, Math.round(l));
      viewport.scrollTop = Math.max(0, Math.round(t));
      livingGrid.syncViewport(vp.k);
      requestAnimationFrame(() => { syncingScroll = false; });
    };
    const surfaceSize = () => {
      const h = viewport.parentElement || viewport;
      const r = h.getBoundingClientRect();
      return { w: Math.floor(r.width || h.clientWidth || 0), h: Math.floor(r.height || h.clientHeight || 0) };
    };
    const measureViewport = () => {
      const s = surfaceSize();
      if (s.w > 10) containerW = s.w;
      if (s.h > 10) viewH = s.h;
    };
    const computeAutoFitK = () => {
      const m = layout.scaleMetrics || optionCScaleMetrics(containerW, viewH);
      const maxAutoK = m.maxAutoK || 1.0;
      if (maxAutoK <= 1.0 || !layout.contentW || !layout.contentH) return 1.0;
      const raw = Math.min((containerW - 64) / layout.contentW, (viewH - 88) / layout.contentH, maxAutoK);
      const k = clampNum(1.0, Number.isFinite(raw) ? raw : 1.0, maxAutoK);
      return Number(k.toFixed(3));
    };
    const syncPannable = () => viewport.classList.toggle(
      'is-pannable',
      Math.ceil(layout.contentW * vp.k) > containerW + 2
        || Math.ceil(layout.contentH * vp.k) > viewH + 2
        || Math.abs(vp.k - vp.autoFitK) > 0.01
    );
    const applyTransform = () => {
      const svgW = Math.max(1, Math.ceil(layout.contentW * vp.k));
      const svgH = Math.max(1, Math.ceil(layout.contentH * vp.k));
      vp.tx = vp.ty = 0;
      setAttrs(svg, { width: svgW, height: svgH, viewBox: `0 0 ${svgW} ${svgH}` });
      vpGroup.setAttribute('transform', `scale(${vp.k.toFixed(3)})`);
      let padTop = 52;
      try {
        const pt = typeof root.getComputedStyle === 'function' ? parseFloat(root.getComputedStyle(viewport).paddingTop) : NaN;
        if (Number.isFinite(pt) && pt > 0) padTop = Math.ceil(pt);
      } catch (_) {}
      const topGuard = Math.max(56, padTop + 4);
      const mt = (viewH > topGuard && svgH < viewH - topGuard) ? Math.max(0, Math.round(0.38 * (viewH - topGuard - svgH))) : 0;
      if (svg.style) svg.style.marginTop = mt > 0 ? `${mt}px` : '0px';
      syncPannable();
      livingGrid.syncViewport(vp.k);
    };
    const resetViewport = () => {
      vp.autoFitK = computeAutoFitK();
      vp.k = vp.autoFitK;
      vp.userControlled = false;
      applyTransform();
      setScroll(0, 0);
      livingGrid.syncGraph({ orientation, zoom: vp.k, nodes: viewModel.nodes, pos: layout.pos });
      renderControls();
    };
    const svgOffsetLeft = () => {
      const dl = svg.getBoundingClientRect().left - viewport.getBoundingClientRect().left;
      return Math.max(0, Math.round(dl + viewport.scrollLeft));
    };
    const svgOffsetTop = () => {
      const dt = svg.getBoundingClientRect().top - viewport.getBoundingClientRect().top;
      return Math.max(0, Math.round(dt + viewport.scrollTop));
    };
    const centerOnBox = (box) => {
      if (box) {
        setScroll(
          svgOffsetLeft() + (box.x + box.w / 2) * vp.k - containerW / 2,
          svgOffsetTop() + (box.y + box.h / 2) * vp.k - viewH / 2
        );
      }
    };
    const centerOnRunning = () => {
      const r = viewModel.nodes.find((n) => n.bucket === 'running');
      if (r) centerOnBox(layout.pos.get(r.key));
    };
    const pickOrientation = () => manualOrientation || N.ui?.getGraphOrientation?.() || N.store?.getState?.()?.prefs?.graphOrientation || 'TD';
    const clearHoverAttrs = () => {
      for (const el of [hoveredNodeEl, hoveredDockEl, hoveredEdgeEl, hoveredEdgeLabelEl]) el?.removeAttribute('data-hover');
      hoveredNodeEl = hoveredDockEl = hoveredEdgeEl = hoveredEdgeLabelEl = null;
      if (!hoveredHoverKey) return;
      hoveredHoverKey = '';
      svg.removeAttribute('data-hovering');
    };
    const dropDock = (k, ex) => {
      if (ex === hoveredDockEl) hoveredDockEl = null;
      ex?.remove();
      dockEls.delete(k);
    };
    const attachDock = (n, box, ex) => {
      const wasH = ex && ex === hoveredDockEl;
      ex?.remove();
      const dk = createDockElement(n, box);
      if (dk) {
        if (wasH) {
          dk.setAttribute('data-hover', 'true');
          hoveredDockEl = dk;
        }
        dockEls.set(n.key, dk);
        docksLayer.appendChild(dk);
      } else {
        if (wasH) hoveredDockEl = null;
        dockEls.delete(n.key);
      }
    };
    const syncRovingTabindex = () => {
      if (!viewModel.nodes.length) return;
      if (!focusedKey || !nodeEls.has(focusedKey)) focusedKey = (selectedKey && nodeEls.has(selectedKey)) ? selectedKey : viewModel.nodes[0].key;
      for (const [k, el] of nodeEls) el.setAttribute('tabindex', k === focusedKey ? '0' : '-1');
    };

    function applyHighlights() {
      const anchor = selectedKey && nodeEls.has(selectedKey) ? selectedKey : null;
      let chain = null;
      if (anchor) {
        const activeNodes = new Set([anchor]);
        const activeEdges = new Set();
        const up = new Map();
        const down = new Map();
        for (const e of viewModel.edges) {
          (up.get(e.to) || up.set(e.to, []).get(e.to)).push(e);
          (down.get(e.from) || down.set(e.from, []).get(e.from)).push(e);
        }
        const walk = (map, fld) => {
          const q = [anchor];
          const seen = new Set([anchor]);
          while (q.length) {
            for (const e of (map.get(q.shift()) || [])) {
              activeEdges.add(e.key);
              activeNodes.add(e[fld]);
              if (seen.has(e[fld])) continue;
              seen.add(e[fld]);
              q.push(e[fld]);
            }
          }
        };
        walk(up, 'from');
        walk(down, 'to');
        chain = { activeNodes, activeEdges };
      }
      svg.setAttribute('data-selected', chain ? 'true' : 'false');
      for (const [k, el] of nodeEls) {
        el.classList.toggle('is-selected', k === selectedKey);
        el.setAttribute('aria-pressed', String(k === selectedKey));
        el.classList.toggle('is-dimmed', Boolean(chain && !chain.activeNodes.has(k)));
      }
      for (const [k, el] of dockEls) el.classList.toggle('is-dimmed', Boolean(chain && !chain.activeNodes.has(k)));
      for (const [k, el] of edgeEls) {
        const hi = Boolean(chain?.activeEdges.has(k));
        const dim = Boolean(chain && !hi);
        el.classList.toggle('is-highlighted', hi);
        el.classList.toggle('is-dimmed', dim);
        el._refs?.lblGroup?.classList.toggle('is-highlighted', hi);
        el._refs?.lblGroup?.classList.toggle('is-dimmed', dim);
      }
    }

    function patchStates(allowEcho) {
      const nodeByKey = new Map(viewModel.nodes.map((n) => [n.key, n]));
      for (const node of viewModel.nodes) {
        const el = nodeEls.get(node.key);
        if (!el) continue;
        const prev = prevBuckets.get(node.key);
        const refs = el._refs;
        const rawStatus = String(node.status || '').trim().toLowerCase();
        const isGhost = node.shape !== 'cluster' && (isGhostBucket(node.bucket) || isGhostBucket(rawStatus));
        const isHold = node.shape !== 'cluster' && (node.bucket === 'waiting_hold' || rawStatus === 'waiting_hold');
        const effectiveBucket = isHold ? 'waiting_hold' : node.bucket;
        el.setAttribute('data-bucket', effectiveBucket);
        el.classList.toggle('is-ghost', isGhost);
        el.classList.toggle('is-hold', isHold);
        el.setAttribute('data-ghost', isGhost ? 'true' : 'false');
        if (node.accordType) el.setAttribute('data-accord', node.accordType);
        else el.removeAttribute('data-accord');
        el.setAttribute('aria-label', node.shape === 'cluster'
          ? `${node.title}, ${node.subtitle}. Press Enter to expand group.` : `${node.title}, ${node.subtitle}`);
        refs.tip.textContent = node.tooltip || `${node.title} — ${node.subtitle}`;
        let [reservedRight, subBadgeReserve, modelRightReserve] = [0, 0, 0];
        const dm = refs.isDense ? (refs.dm || denseCardMetrics({ w: refs.boxW, h: refs.boxH, wideInfo: refs.wideInfo })) : null;
        let ghostTextStart = refs.isDense ? dm.padX : (refs.shape === 'cluster' ? (refs.leftPad || 16) : ((refs.leftPad || 12) + 18));
        if (refs.ghostRingEl) {
          if (isGhost) {
            const ringKind = effectiveBucket === 'superseded' ? 'superseded' : 'cancelled';
            const ringX = refs.isDense ? dm.padX : (refs.leftPad || 12);
            const ringY = refs.isDense ? (dm.iconTopY + Math.round((dm.iconSize - 24) / 2)) : 14;
            setAttrs(refs.ghostRingEl, {
              'data-ring-kind': ringKind,
              'data-ring-symbol': ringKind === 'superseded' ? '↩' : '×',
              transform: tx(ringX, ringY),
            });
            refs.ghostRingMark?.setAttribute('d', ringKind === 'superseded' ? GHOST_RING_RET_PATH : GHOST_RING_X_PATH);
            showEl(refs.ghostRingEl, true);
            ghostTextStart = refs.isDense ? (dm.padX + 32) : ((refs.leftPad || 12) + 30);
            if (!refs.isDense && refs.glyphHost) showEl(refs.glyphHost, false);
          } else {
            showEl(refs.ghostRingEl, false);
            if (!refs.isDense && refs.shape !== 'cluster' && refs.glyphHost) showEl(refs.glyphHost, true);
          }
        }
        refs.titleEl?.setAttribute('x', String(ghostTextStart));
        refs.subEl?.setAttribute('x', String(ghostTextStart));
        const resolvedBadge = node.modelBadge || (node.modelTag ? N.fmt?.resolveModelBadge?.(node.modelTag, N.state?.models) : null);
        const witSummary = computeWitnessSummary(node.witnessPips, effectiveBucket, rawStatus);
        if (refs.isDense) {
          const stHex = NODE_STATUS_COLORS[effectiveBucket] || '#64748b';
          const elHex = isGhost ? stHex : resolveNodeElementHex(resolvedBadge, stHex);
          const gradSig = `${stHex}|${elHex}|${isGhost ? 1 : 0}`;
          if (refs.gradSig !== gradSig) {
            refs.gradSig = gradSig;
            refs.leftStop0?.setAttribute('stop-color', stHex);
            refs.leftStop1?.setAttribute('stop-color', elHex);
            refs.mistStop0?.setAttribute('stop-color', elHex);
            refs.mistStop0?.setAttribute('stop-opacity', isGhost || effectiveBucket === 'pending' ? '0' : '0.24');
            refs.topStop0?.setAttribute('stop-color', stHex);
            refs.topStop0?.setAttribute('stop-opacity', isGhost || effectiveBucket === 'pending' ? '0' : '0.12');
          }
          if (refs.crownEl) {
            const skin = getDockProgressStyle();
            const cSegs = nodeCrownSegments(node, effectiveBucket, witSummary);
            const cSig = `${skin}|${cSegs.join(',')}|${elHex}|${refs.boxW}`;
            if (refs.crownSig !== cSig) {
              refs.crownSig = cSig;
              const ch = renderNodeCrownBar(refs.crownEl, cSegs, refs.boxW, elHex, skin, refs.idSeed);
              refs.accentEl?.setAttribute('y', String(ch));
              refs.accentEl?.setAttribute('height', String(Math.max(10, refs.boxH - ch)));
            }
          }
        }
        if (refs.subBadgeEl) {
          if (node.subSwarmId && node.subSwarmBadge) {
            const pillW = Math.min(Math.max(42, Math.round(node.subSwarmBadge.length * 7.2 + 14)), Math.max(44, refs.boxW - 44));
            setAttrs(refs.subBadgeEl, {
              'data-subswarm-id': node.subSwarmId, 'aria-label': `Open child swarm ${node.subSwarmBadge}`,
              transform: `translate(${Math.max(24, refs.boxW - pillW - (node.convId ? 38 : 10))},${refs.isDense ? dm.subBadgeY : 5})`,
            });
            showEl(refs.subBadgeEl, true);
            refs.subBadgeBg.setAttribute('width', String(pillW));
            refs.subBadgeTxt.textContent = trim(node.subSwarmBadge, Math.max(4, Math.floor((pillW - 10) / 7)));
            subBadgeReserve = pillW + (node.convId ? 28 : 4);
            reservedRight = subBadgeReserve;
          } else {
            refs.subBadgeEl.setAttribute('data-subswarm-id', '');
            showEl(refs.subBadgeEl, false);
          }
        }
        if (refs.modelPillEl) {
          const badge = resolvedBadge;
          if (badge && (badge.fullLabel || badge.text)) {
            const iconSize = refs.isDense ? dm.iconSize : 24;
            const sig = `${badge.sig}:${badge.kind}:${badge.pack}:${iconSize}`;
            if (refs.modelBadgeSig !== sig) {
              const d = populateModelBadge(refs.modelPillEl, badge, { variant: 'node', seed: node.key, size: iconSize });
              Object.assign(refs, { modelBadgeSig: sig, modelBadgeW: d.w, modelBadgeH: d.h });
            }
            const [bw, bh] = [refs.modelBadgeW || iconSize, refs.modelBadgeH || 24];
            const rOff = subBadgeReserve ? (subBadgeReserve + 10) : (refs.isDense ? 10 : (badge.kind === 'pill' ? 8 : 5));
            const topY = refs.isDense ? (bh >= 24 ? dm.iconTopY : dm.iconTopYSmall) : (bh >= 24 ? 5 : bh >= 20 ? 6 : 7);
            refs.modelPillEl.setAttribute('transform', `translate(${Math.max(24, refs.boxW - bw - rOff)},${topY})`);
            showEl(refs.modelPillEl, true);
            modelRightReserve = bw + rOff;
            reservedRight = Math.max(reservedRight, modelRightReserve + 4, node.convId ? 30 : 0);
          } else {
            if (refs.modelBadgeSig !== '') {
              clearEl(refs.modelPillEl);
              refs.modelPillEl.removeAttribute('data-model-tone');
              Object.assign(refs, { modelBadgeSig: '', modelBadgeW: 0, modelBadgeH: 0 });
            }
            showEl(refs.modelPillEl, false);
            if (node.convId) reservedRight = Math.max(reservedRight, 30);
          }
        }
        if (refs.tokenEl) {
          const tok = (!node.subSwarmBadge && node.tokenLabel) ? node.tokenLabel : '';
          if (tok) {
            const tokX = modelRightReserve > 0 ? Math.max(40, refs.boxW - modelRightReserve - 6) : (refs.boxW - 10);
            refs.tokenEl.setAttribute('x', String(tokX));
            refs.tokenEl.textContent = tok;
            showEl(refs.tokenEl, true);
            reservedRight = Math.max(reservedRight, (refs.boxW - tokX) + Math.round(tok.length * 6.9 + 8));
          } else {
            refs.tokenEl.textContent = '';
            showEl(refs.tokenEl, false);
          }
        }
        const pipsReserved = (!refs.isDense && refs.witPipsEl) ? populateWitnessPips(refs.witPipsEl, node.witnessPips || [], refs.boxW - 10, 34) : 0;
        let subRightReserve = refs.isDense ? (modelRightReserve > 0 ? modelRightReserve + 6 : 8) : pipsReserved;
        if (refs.statusPillEl) {
          const pillBucket = isHold ? 'waiting_hold' : (isGhostBucket(node.bucket) ? node.bucket : (isGhostBucket(rawStatus) ? rawStatus : ''));
          const pillLabel = node.statusPillLabel
            || (isHold ? 'On hold'
              : pillBucket ? (formatStatusLabel ? formatStatusLabel(pillBucket) : sentenceCase(pillBucket))
              : '');
          if (pillLabel) {
            const pillTxt = trim(pillLabel, 12);
            const pillW = Math.min(Math.max(46, Math.round(pillTxt.length * 6.7 + 14)), Math.max(48, refs.boxW - 44));
            const placeRow2 = Boolean(subBadgeReserve || modelRightReserve);
            const pillX = refs.isDense
              ? Math.max(28, refs.boxW - pillW - (modelRightReserve ? modelRightReserve + 8 : 10))
              : (placeRow2 ? Math.max(28, refs.boxW - pillW - (pipsReserved ? pipsReserved + 6 : 8)) : Math.max(28, refs.boxW - pillW - 8));
            const pillY = refs.isDense ? dm.row2PillY : (placeRow2 ? 25 : 6);
            refs.statusPillEl.setAttribute('transform', `translate(${pillX},${pillY})`);
            refs.statusPillEl.setAttribute('data-status-bucket', pillBucket || effectiveBucket || '');
            refs.statusBg.setAttribute('width', String(pillW));
            if (refs.statusTxt.textContent !== pillTxt) refs.statusTxt.textContent = pillTxt;
            if (refs.statusTip) refs.statusTip.textContent = pillTxt;
            showEl(refs.statusPillEl, true);
            if (refs.isDense || placeRow2) subRightReserve = Math.max(subRightReserve, (refs.boxW - pillX) + 6);
            else reservedRight = Math.max(reservedRight, pillW + 10);
          } else {
            refs.statusPillEl.removeAttribute('data-status-bucket');
            showEl(refs.statusPillEl, false);
          }
        }
        if (refs.isDense) {
          // Row 2 right: quiet cloud host pill (aligned just left of the 3D elemental icon)
          if (refs.hostPillEl) {
            const hostLbl = node.hostTag || (node.hostFull ? cleanFullHostLabel(node.hostFull, '') : '');
            const statusShowing = refs.statusPillEl && refs.statusPillEl.style.display !== 'none';
            if (hostLbl && !statusShowing) {
              const fullHost = cleanFullHostLabel(node.hostFull, hostLbl);
              const charW = dm.metaFont >= 12.3 ? 7.2 : 6.8;
              const rightEdge = refs.boxW - (modelRightReserve ? modelRightReserve + 8 : 10);
              const subLen = Math.min(16, String(node.subtitle || '').length);
              const minHx = dm.wideInfo
                ? Math.max(88, Math.min(Math.round(refs.boxW * 0.44), Math.round(dm.padX + subLen * (dm.metaFont >= 12.3 ? 6.6 : 6.2) + 10)))
                : 82;
              const maxPillW = dm.wideInfo
                ? Math.min(168, Math.max(0, rightEdge - minHx))
                : Math.min(104, Math.max(0, rightEdge - 82));
              const fullCandidate = `☁ ${trim(fullHost, 20)}`;
              const fullNeedW = Math.max(44, Math.round(fullCandidate.length * charW + 12));
              const compactCandidate = `☁ ${trim(hostLbl, 10)}`;
              const compactNeedW = Math.max(44, Math.round(compactCandidate.length * charW + 12));
              const useFull = dm.wideInfo && fullHost && fullNeedW <= maxPillW;
              const displayHost = useFull ? fullCandidate : compactCandidate;
              const hW = Math.min(maxPillW || 104, useFull ? fullNeedW : compactNeedW);
              const hx = Math.max(dm.wideInfo ? minHx : 82, rightEdge - hW);
              if (rightEdge - hx >= 42) {
                refs.hostPillEl.setAttribute('transform', tx(hx, dm.row2PillY));
                refs.hostBg.setAttribute('width', String(hW));
                if (refs.hostTxt.textContent !== displayHost) refs.hostTxt.textContent = displayHost;
                if (refs.hostTip) refs.hostTip.textContent = `Remote host: ${node.hostFull || hostLbl} (Comlink)`;
                showEl(refs.hostPillEl, true);
                subRightReserve = Math.max(subRightReserve, (refs.boxW - hx) + 8);
              } else {
                showEl(refs.hostPillEl, false);
              }
            } else {
              showEl(refs.hostPillEl, false);
            }
          }
          // Row 3: Tokens (left) ↔ Duration + Retry Pill (g2+ only) + Shield/Dissent (right)
          if (refs.footerTokEl) {
            const tokStr = node.tokenLabel || '—';
            if (refs.footerTokEl.textContent !== tokStr) refs.footerTokEl.textContent = tokStr;
          }
          let footRightX = refs.boxW - 11;
          if (refs.witBadgeEl) {
            const wbW = populateWitnessBadge(refs.witBadgeEl, witSummary, effectiveBucket, footRightX, dm.footerY, dm.metaFont);
            if (wbW > 0) footRightX -= (wbW + 7);
          }
          if (refs.retryPillEl) {
            if (node.isRetry && node.genLabel) {
              const rW = Math.max(24, Math.round(node.genLabel.length * (dm.metaFont >= 12.3 ? 7.5 : 7.2) + 10));
              const rx = Math.round(footRightX - rW);
              refs.retryPillEl.setAttribute('transform', tx(rx, dm.retryPillY));
              refs.retryBg.setAttribute('width', String(rW));
              if (refs.retryTxt.textContent !== node.genLabel) refs.retryTxt.textContent = node.genLabel;
              showEl(refs.retryPillEl, true);
              footRightX = rx - 7;
            } else {
              showEl(refs.retryPillEl, false);
            }
          }
          if (refs.footerMetaEl) {
            const durStr = node.durationLabel || (effectiveBucket === 'pending' ? 'queued' : '');
            refs.footerMetaEl.setAttribute('x', String(Math.max(58, Math.round(footRightX))));
            if (refs.footerMetaEl.textContent !== durStr) refs.footerMetaEl.textContent = durStr;
          }
        } else {
          if (refs.footerTokEl) {
            const t = node.tokenLabel || (node.hostTag ? '' : '—');
            if (refs.footerTokEl.textContent !== t) refs.footerTokEl.textContent = t;
          }
          if (refs.hostPillEl) {
            const hostLbl = node.hostTag || '';
            const mc = ((node.durationLabel || '').length + (node.genLabel || '').length) + (node.durationLabel && node.genLabel ? 3 : 0);
            const hx = node.tokenLabel ? Math.round(12 + node.tokenLabel.length * 6.9 + 6) : 10;
            const availW = refs.boxW - 10 - (mc > 0 ? Math.round(mc * 6.5 + 10) : 0) - hx - 4;
            if (hostLbl && availW >= 36) {
              const shown = trim(hostLbl, Math.max(4, Math.floor((availW - 10) / 7.1)));
              refs.hostPillEl.setAttribute('transform', `translate(${hx},51)`);
              refs.hostBg.setAttribute('width', String(Math.min(availW, Math.max(34, Math.round(shown.length * 7.1 + 10)))));
              if (refs.hostTxt.textContent !== shown) refs.hostTxt.textContent = shown;
              if (refs.hostTip) refs.hostTip.textContent = `Remote host: ${node.hostFull || hostLbl} (Comlink)`;
              showEl(refs.hostPillEl, true);
            } else showEl(refs.hostPillEl, false);
          }
          if (refs.footerMetaEl) {
            populateMetaLine(refs.footerMetaEl, node.durationLabel || '', node.genLabel || '', Boolean(node.isRetry), 'node-footer-gen');
          }
        }
        if (refs.shape === 'cluster') {
          const cd = parseClusterCardDisplay(node);
          let clusterRightReserve = 0;
          if (refs.clusterCountEl && refs.clusterUnitEl) {
            if (cd.count) {
              refs.clusterCountEl.setAttribute('x', String(refs.boxW - 14));
              refs.clusterUnitEl.setAttribute('x', String(refs.boxW - 14));
              if (refs.clusterCountEl.textContent !== cd.count) refs.clusterCountEl.textContent = cd.count;
              if (refs.clusterUnitEl.textContent !== cd.unit) refs.clusterUnitEl.textContent = cd.unit;
              showEl(refs.clusterCountEl, true);
              showEl(refs.clusterUnitEl, Boolean(cd.unit));
              const countW = Math.ceil(cd.count.length * 11.2);
              const unitW = cd.unit ? Math.ceil(cd.unit.length * 6.8) : 0;
              clusterRightReserve = Math.max(countW, unitW) + 18;
            } else {
              refs.clusterCountEl.textContent = '';
              refs.clusterUnitEl.textContent = '';
              showEl(refs.clusterCountEl, false);
              showEl(refs.clusterUnitEl, false);
            }
          }
          const clusterAvailPx = Math.max(40, refs.boxW - ghostTextStart - (clusterRightReserve > 0 ? clusterRightReserve + 12 : 14));
          const nextTitle = trim(cd.title, Math.max(4, Math.floor(clusterAvailPx / 8.0)));
          const nextSub = trim(node.subtitle || '', Math.max(4, Math.floor(clusterAvailPx / 6.7)));
          if (refs.titleEl.textContent !== nextTitle) refs.titleEl.textContent = nextTitle;
          if (refs.subEl.textContent !== nextSub) refs.subEl.textContent = nextSub;
        } else {
          const titleCharPx = refs.isDense ? (7.2 + dm.hT * 0.2) : 7.4;
          const titleRightMargin = refs.shape === 'hex' ? 14 : (reservedRight > 0 ? reservedRight + 4 : 12);
          const titleAvailPx = Math.max(32, refs.boxW - ghostTextStart - titleRightMargin);
          const minTitleChars = isGhost || reservedRight > 0 ? 4 : 8;
          const nextTitle = trim(node.title, Math.max(minTitleChars, Math.floor(titleAvailPx / titleCharPx)));
          const rawSub = node.subtitle || (isHold ? 'On hold' : '');
          const subCharPx = refs.isDense ? (6.6 + dm.hT * 0.3) : 6.7;
          const subRightMargin = refs.shape === 'hex' ? 14 : (subRightReserve > 0 ? subRightReserve + 2 : 12);
          const subAvailPx = refs.boxW - ghostTextStart - subRightMargin;
          const nextSub = subAvailPx < 22
            ? ''
            : trim(rawSub, Math.max(isGhost || subRightReserve > 0 ? 3 : 8, Math.floor(subAvailPx / subCharPx)));
          if (refs.titleEl.textContent !== nextTitle) refs.titleEl.textContent = nextTitle;
          if (refs.subEl.textContent !== nextSub) refs.subEl.textContent = nextSub;
          if (!refs.isDense && !isGhost) {
            const nextGlyph = glyphIdForNode(effectiveBucket, { cluster: false, sealed: node.accordType === 'sealed' });
            if (refs.glyphId !== nextGlyph) {
              refs.glyphId = nextGlyph;
              populateGlyphHost(refs.glyphHost, nextGlyph);
            }
          }
        }
        if (refs.hopEl) {
          const cid = node.convId || '';
          el.setAttribute('data-has-hop', cid ? 'true' : 'false');
          setAttrs(refs.hopEl, { 'data-hop-conv': cid, 'aria-label': cid ? `Open chat for ${node.title}` : '' });
          showEl(refs.hopEl, Boolean(cid));
        }
        if (allowEcho && prev && prev !== node.bucket && node.shape !== 'cluster') {
          el.classList.remove('state-echo');
          if (typeof requestAnimationFrame === 'function') requestAnimationFrame(() => el.classList.add('state-echo'));
          else el.classList.add('state-echo');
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
        const [src, dst] = [nodeByKey.get(edge.from), nodeByKey.get(edge.to)];
        const feeding = Boolean(dst?.bucket === 'running' && src && ['ok', 'waiting', 'running'].includes(src.bucket));
        const issue = !feeding && dst?.bucket === 'failed';
        const blocked = !feeding && !issue && dst?.bucket === 'blocked';
        const recovery = !feeding && !issue && !blocked && (
          (src?.bucket === 'superseded' && edge.isBranchCondition && edge.label === 'incomplete')
          || edge.kind === 'superseded' || Boolean(edge.isRecovery)
        );
        const bypassed = !feeding && !issue && !blocked && !recovery && Boolean(
          dst?.bucket === 'bypassed' || src?.bucket === 'bypassed'
          || isGhostBucket(dst?.bucket) || isGhostBucket(src?.bucket)
        );
        [['is-feeding', feeding], ['is-issue', issue], ['is-blocked', blocked],
          ['is-recovery', recovery], ['is-bypassed', bypassed]].forEach(([c, on]) => el.classList.toggle(c, on));
      }
      applyHighlights();
      syncRovingTabindex();
      gyroPrune();
      gyroSchedule();
    }

    function renderControls() {
      if (!controlsEl) return;
      if (!viewModel.nodes.length) {
        controlsEl.innerHTML = '';
        return;
      }
      const overflows = Math.ceil(layout.contentW * vp.k) > containerW + 2 || Math.ceil(layout.contentH * vp.k) > viewH + 2;
      const parts = [];
      const btn = (gc, cls, txt, extra = '') => `<button type="button" class="gc-btn${cls}" data-gc="${gc}"${extra}>${txt}</button>`;
      if (viewModel.nodes.some((n) => n.bucket === 'running') && (overflows || vp.userControlled)) {
        const fAttr = ` aria-pressed="${vp.followActive}" title="Follow active node"`;
        parts.push(btn('follow', vp.followActive ? ' active' : '', 'Follow active', fAttr));
      }
      if (vp.userControlled) parts.push(btn('reset', '', 'Recenter', ' title="Reset viewport"'));
      if (expandedClusters.size > 0) parts.push(btn('collapse', '', 'Collapse', ' title="Collapse expanded groups"'));
      if (containerW >= 760 && layout.layers.length >= 2) {
        const nextLbl = orientation === 'LR' ? '↓ TD' : '→ LR';
        parts.push(btn('orient', '', nextLbl, ` title="Switch layout to ${orientation === 'LR' ? 'top-down' : 'left-to-right'}"`));
      }
      if (legendItems.length > 1) parts.push(btn('legend', '', '?', ' aria-label="Toggle edge legend" title="Edge legend"'));
      if (overflows || Math.abs(vp.k - vp.autoFitK) > 0.01 || viewModel.nodes.length >= 4) {
        if (parts.length) parts.push('<span class="gc-sep" aria-hidden="true"></span>');
        parts.push(btn('out', '', '−', ' aria-label="Zoom out" title="Zoom out"'),
          btn('in', '', '+', ' aria-label="Zoom in" title="Zoom in"'),
          btn('reset-icon', '', '⊡', ' aria-label="Reset zoom" title="Reset zoom"'));
      }
      controlsEl.innerHTML = parts.join('');
    }
    function clearLayers() {
      clearHoverAttrs();
      [nodeEls, dockEls, edgeEls].forEach((m) => m.clear());
      [edgesLayer, docksLayer, nodesLayer, labelsLayer].forEach((l) => {
        l.innerHTML = '';
      });
      gyroPrune();
    }
    function commit(model) {
      rawModel = model;
      legendItems = model.legend || [];
      if (model.graphId !== currentGraphId) {
        currentGraphId = model.graphId;
        expandedClusters.clear();
        prevBuckets.clear();
        clearHoverAttrs();
        focusedKey = manualOrientation = null;
        topoSig = '';
        vp = { tx: 0, ty: 0, k: 1, autoFitK: 1, userControlled: false, followActive: false };
      }
      selectedKey = model.selectedKey || null;
      if (!model.nodes.length) {
        topoSig = 'empty';
        viewModel = { nodes: [], edges: [] };
        clearLayers();
        setAttrs(svg, { width: 0, height: 0 });
        if (svg.style) svg.style.marginTop = '0px';
        svg.classList.add('hidden');
        if (emptyEl) {
          emptyEl.textContent = model.emptyText || 'Nothing to display.';
          emptyEl.classList.remove('hidden');
        }
        return renderControls();
      }
      svg.classList.remove('hidden');
      emptyEl?.classList.add('hidden');
      const curUiScale = readUIScalePref();
      const uiScaleChanged = lastUiScale !== '' && curUiScale !== lastUiScale;
      lastUiScale = curUiScale;
      const curPrefOrient = N.ui?.getGraphOrientation?.() || N.store?.getState?.()?.prefs?.graphOrientation || '';
      if (curPrefOrient && lastPrefOrientation && curPrefOrient !== lastPrefOrientation) {
        manualOrientation = null;
        vp.userControlled = false;
      }
      if (curPrefOrient) lastPrefOrientation = curPrefOrient;
      if (uiScaleChanged) vp.userControlled = false;

      measureViewport();
      const clustered = clusterGraph(model, expandedClusters);
      const layoutW = containerW >= 500 ? containerW - 20 : containerW;
      const hadPrev = topoSig !== '' && topoSig !== 'empty';
      const prevOrientation = orientation;
      orientation = pickOrientation(clustered.nodes, clustered.edges, layoutW);
      const orientationChanged = hadPrev && prevOrientation !== orientation;
      if (orientationChanged) vp.userControlled = false;

      layout = computeLayout(clustered.nodes, clustered.edges, layoutW, orientation, viewH, curUiScale, containerW);
      viewModel = clustered;
      vp.autoFitK = computeAutoFitK();
      if (!vp.userControlled) vp.k = vp.autoFitK;

      const nextTopoSig = [
        currentGraphId, orientation, clustered.nodes.map((n) => `${n.key}:${n.shape}:${n.dense ? 1 : 0}`).join(';'),
        clustered.edges.map((e) => `${e.key}:${e.isBranchCondition ? 1 : 0}:${e.label || ''}`).join(';'),
      ].join('|');
      if (nextTopoSig !== topoSig) {
        const prevActive = document.activeElement?.closest?.('[data-node-key]')?.getAttribute('data-node-key') || null;
        topoSig = nextTopoSig;
        clearLayers();
        for (const e of viewModel.edges) {
          const [s, d] = [layout.pos.get(e.from), layout.pos.get(e.to)];
          if (!s || !d) continue;
          const el = createEdgeElement(e, edgeGeometry(s, d, orientation), markerId);
          edgeEls.set(e.key, el);
          edgesLayer.appendChild(el);
          if (el._refs?.lblGroup) labelsLayer.appendChild(el._refs.lblGroup);
        }
        for (const n of viewModel.nodes) {
          const box = layout.pos.get(n.key);
          if (!box) continue;
          const el = createNodeElement(n, box, markerId);
          nodeEls.set(n.key, el);
          nodesLayer.appendChild(el);
          if (n.dock && box.dockM) attachDock(n, box, null);
        }
        patchStates(false);
        applyTransform();
        if (!vp.userControlled) setScroll(0, 0);
        if (prevActive && nodeEls.has(prevActive)) nodeEls.get(prevActive).focus({ preventScroll: true });
      } else {
        for (const n of viewModel.nodes) {
          const [el, b] = [nodeEls.get(n.key), layout.pos.get(n.key)];
          if (el && b) updateNodeGeometry(el, n, b);
        }
        for (const e of viewModel.edges) {
          const [el, s, d] = [edgeEls.get(e.key), layout.pos.get(e.from), layout.pos.get(e.to)];
          if (el && s && d) updateEdgeGeometry(el, edgeGeometry(s, d, orientation));
        }
        const live = new Set();
        for (const n of viewModel.nodes) {
          const [box, ex] = [layout.pos.get(n.key), dockEls.get(n.key)];
          if (!box || !n.dock || !box.dockM) {
            if (ex) dropDock(n.key, ex);
            continue;
          }
          live.add(n.key);
          if (ex && ex._dockMeta?.contentSig === dockContentSig(box, n.dock)) {
            const [dx, dy] = [box.x - ex._dockMeta.baseX, box.y - ex._dockMeta.baseY];
            if (dx || dy) ex.setAttribute('transform', tx(dx, dy));
            else ex.removeAttribute('transform');
            continue;
          }
          attachDock(n, box, ex);
        }
        for (const [k, ex] of dockEls) if (!live.has(k)) dropDock(k, ex);
        patchStates(hadPrev);
        applyTransform();
        if ((uiScaleChanged || orientationChanged) && !vp.userControlled) setScroll(0, 0);
        else if (vp.followActive && !vp.userControlled) centerOnRunning();
      }
      if (legendEl) {
        legendEl.innerHTML = legendItems.map((it) => `<div class="leg-item">${it.swatch}<span>${N.fmt.esc(it.label)}</span></div>`).join('');
      }
      livingGrid.syncGraph({ orientation, zoom: vp.k, nodes: viewModel.nodes, pos: layout.pos });
      renderControls();
    }
    function update(model, opts = {}) {
      const crit = !rawModel || model.graphId !== currentGraphId || model.nodes.some((n) => {
        const p = prevBuckets.get(n.key);
        return p && p !== n.bucket && (n.bucket === 'failed' || n.bucket === 'blocked');
      });
      if (opts.immediate || crit) {
        if (coalesceTimer) clearTimeout(coalesceTimer);
        coalesceTimer = pendingRaw = null;
        return commit(model);
      }
      pendingRaw = model;
      if (!coalesceTimer) {
        coalesceTimer = setTimeout(() => {
          coalesceTimer = null;
          if (!pendingRaw) return;
          const n = pendingRaw;
          pendingRaw = null;
          commit(n);
        }, 180);
      }
    }

    const findNode = (key) => viewModel.nodes.find((n) => n.key === key) || null;
    const activateNode = (node, openChat) => {
      if (!node) return;
      if (node.shape === 'cluster') {
        expandedClusters.add(node.key);
        if (rawModel) commit(rawModel);
      } else if (openChat && node.convId) onOpenChat?.(node.convId);
      else onSelect?.(node);
    };
    let drag = null;
    let suppressClick = false;
    viewport.addEventListener('scroll', () => {
      livingGrid.syncViewport(vp.k);
      if (syncingScroll || drag?.moved) return;
      const scrolled = viewport.scrollLeft > 2 || viewport.scrollTop > 2;
      if (scrolled && !vp.userControlled) {
        vp.userControlled = true;
        vp.followActive = false;
        renderControls();
      } else if (!scrolled && vp.userControlled && Math.abs(vp.k - vp.autoFitK) <= 0.01) {
        vp.userControlled = false;
        renderControls();
      }
    }, { passive: true });
    viewport.addEventListener('pointerdown', (e) => {
      if (e.button !== 0) return;
      const r = viewport.getBoundingClientRect();
      if (e.clientX - r.left > viewport.clientWidth || e.clientY - r.top > viewport.clientHeight) return;
      if (viewport.scrollWidth <= viewport.clientWidth + 2 && viewport.scrollHeight <= viewport.clientHeight + 2 && Math.abs(vp.k - vp.autoFitK) <= 0.01) return;
      drag = { id: e.pointerId, sx: e.clientX, sy: e.clientY, sl: viewport.scrollLeft, st: viewport.scrollTop, moved: false };
    });
    viewport.addEventListener('pointermove', (e) => {
      livingGrid.onPointerMove(e.clientX, e.clientY);
      if (!drag || e.pointerId !== drag.id) return;
      const [dx, dy] = [e.clientX - drag.sx, e.clientY - drag.sy];
      if (!drag.moved && Math.hypot(dx, dy) > 5) {
        drag.moved = true;
        viewport.classList.add('is-dragging');
        try { viewport.setPointerCapture(e.pointerId); } catch (_) {}
      }
      if (!drag.moved) return;
      setScroll(drag.sl - dx, drag.st - dy);
      vp.userControlled = true;
      vp.followActive = false;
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
    viewport.addEventListener('pointerleave', () => livingGrid.onPointerLeave());
    const zoomAt = (nextK, cx, cy) => {
      if (nextK === vp.k) return;
      const wx = (viewport.scrollLeft + cx - svgOffsetLeft()) / vp.k;
      const wy = (viewport.scrollTop + cy - svgOffsetTop()) / vp.k;
      vp.k = nextK;
      vp.userControlled = true;
      vp.followActive = false;
      applyTransform();
      setScroll(wx * vp.k + svgOffsetLeft() - cx, wy * vp.k + svgOffsetTop() - cy);
      renderControls();
    };
    const zoomBy = (f) => zoomAt(Math.min(2.2, Math.max(0.65, vp.k * f)), containerW / 2, viewH / 2);
    viewport.addEventListener('wheel', (e) => {
      if ((!e.ctrlKey && !e.metaKey) || !viewModel.nodes.length) return;
      e.preventDefault();
      const r = viewport.getBoundingClientRect();
      zoomAt(Math.min(2.2, Math.max(0.65, vp.k * (e.deltaY < 0 ? 1.12 : 0.89))), e.clientX - r.left, e.clientY - r.top);
    }, { passive: false });
    const gcActions = {
      in: () => zoomBy(1.18), out: () => zoomBy(0.84), reset: resetViewport, 'reset-icon': resetViewport,
      follow: () => {
        vp.followActive = !vp.followActive;
        if (vp.followActive) {
          vp.userControlled = false;
          centerOnRunning();
        }
        renderControls();
      },
      collapse: () => {
        expandedClusters.clear();
        if (rawModel) commit(rawModel);
      },
      orient: () => {
        const next = orientation === 'LR' ? 'TD' : 'LR';
        vp.userControlled = false;
        if (N.ui?.setGraphOrientation) {
          manualOrientation = null;
          N.ui.setGraphOrientation(next);
        } else {
          manualOrientation = next;
          if (rawModel) commit(rawModel);
        }
      },
      legend: () => {
        if (!legendEl) return;
        const open = legendEl.classList.contains('hidden');
        N.ui.closeAllPopovers(open ? legendEl.id : null);
        legendEl.classList.toggle('hidden', !open);
      },
    };
    controlsEl?.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-gc]');
      if (!btn) return;
      e.stopPropagation();
      gcActions[btn.dataset.gc]?.();
    });
    svg.addEventListener('click', (e) => {
      if (suppressClick) return;
      for (const [attr, fn] of [
        ['data-subswarm-id', onOpenSubSwarm], ['data-dock-toggle', onToggleSubSwarm],
        ['data-folded-toggle', onToggleFoldedDone], ['data-hop-conv', onOpenChat],
      ]) {
        const val = e.target.closest(`[${attr}]`)?.getAttribute(attr);
        if (!val) continue;
        e.stopPropagation();
        return fn?.(val);
      }
      const key = e.target.closest('[data-node-key]')?.getAttribute('data-node-key');
      if (!key) return;
      livingGrid.emitPulse(e.clientX, e.clientY, 0.92, false);
      focusedKey = key;
      syncRovingTabindex();
      activateNode(findNode(key), e.shiftKey);
    });
    svg.addEventListener('dblclick', (e) => {
      if (e.target.closest('[data-hop-conv],[data-subswarm-id],[data-dock-toggle],[data-folded-toggle]')) return;
      const g = e.target.closest('[data-node-key]');
      if (!g) {
        if (vp.userControlled) resetViewport();
        return;
      }
      const n = findNode(g.getAttribute('data-node-key'));
      if (n && n.shape !== 'cluster' && n.convId) onOpenChat?.(n.convId);
    });
    svg.addEventListener('mouseover', (e) => {
      const g = e.target.closest('[data-node-key]');
      const dockG = !g ? e.target.closest('[data-dock-for]') : null;
      const edgeG = (!g && !dockG) ? e.target.closest('[data-edge-key]') : null;
      const nextKey = g ? `n:${g.getAttribute('data-node-key')}`
        : dockG ? `d:${dockG.getAttribute('data-dock-for')}` : edgeG ? `e:${edgeG.getAttribute('data-edge-key')}` : '';
      if (nextKey === hoveredHoverKey) return;
      clearHoverAttrs();
      if (!nextKey) return;
      hoveredHoverKey = nextKey;
      svg.setAttribute('data-hovering', 'true');
      if (g || dockG) {
        const k = g ? g.getAttribute('data-node-key') : dockG.getAttribute('data-dock-for');
        hoveredNodeEl = nodeEls.get(k) || g || null;
        hoveredDockEl = dockEls.get(k) || dockG || null;
        hoveredNodeEl?.setAttribute('data-hover', 'true');
        hoveredDockEl?.setAttribute('data-hover', 'true');
        if (hoveredNodeEl && typeof hoveredNodeEl.getBoundingClientRect === 'function') {
          const nr = hoveredNodeEl.getBoundingClientRect();
          if (nr.width > 0) livingGrid.emitPulse(nr.left + nr.width * 0.5, nr.top + nr.height * 0.5, 0.42, false);
        }
      } else if (edgeG) {
        hoveredEdgeEl = edgeG;
        hoveredEdgeLabelEl = edgeG._refs?.lblGroup || null;
        hoveredEdgeEl.setAttribute('data-hover', 'true');
        hoveredEdgeLabelEl?.setAttribute('data-hover', 'true');
      }
    });
    svg.addEventListener('mouseleave', clearHoverAttrs);
    svg.addEventListener('keydown', (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      const key = e.target.closest('[data-node-key]')?.getAttribute('data-node-key');
      if (!key || !layout.layers.length) return;
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        return activateNode(findNode(key), e.shiftKey);
      }
      let [li, si] = [-1, -1];
      layout.layers.forEach((l, i) => {
        const idx = l.findIndex((n) => n.key === key);
        if (idx < 0) return;
        li = i;
        si = idx;
      });
      if (li < 0) return;
      const L = layout.layers;
      const moves = (orientation === 'LR' && L.length > 1)
        ? { ArrowRight: [1, 0], ArrowLeft: [-1, 0], ArrowDown: [0, 1], ArrowUp: [0, -1] }
        : { ArrowDown: [1, 0], ArrowUp: [-1, 0], ArrowRight: [0, 1], ArrowLeft: [0, -1] };
      let nextNode = null;
      if (moves[e.key]) {
        const [dl, ds] = moves[e.key];
        const row = L[Math.max(0, Math.min(L.length - 1, li + dl))];
        nextNode = row[Math.max(0, Math.min(row.length - 1, si + ds))];
      } else if (e.key === 'Home') nextNode = L[0][0];
      else if (e.key === 'End') nextNode = L[L.length - 1][L[L.length - 1].length - 1];
      if (nextNode && nodeEls.has(nextNode.key)) {
        e.preventDefault();
        focusedKey = nextNode.key;
        syncRovingTabindex();
        nodeEls.get(nextNode.key).focus();
      }
    });
    return {
      update, resetViewport,
      getOrientation: () => orientation,
      getZoom: () => vp.k,
      getAutoFitK: () => vp.autoFitK,
      isUserControlled: () => vp.userControlled,
      getScaleMetrics: () => layout.scaleMetrics || optionCScaleMetrics(containerW, viewH),
      clearManualOrientation() {
        if (manualOrientation !== null) {
          manualOrientation = null;
          vp.userControlled = false;
        }
      },
      setOrientation(next) {
        const dir = next === 'LR' ? 'LR' : 'TD';
        vp.userControlled = false;
        if (N.ui?.setGraphOrientation) {
          manualOrientation = null;
          N.ui.setGraphOrientation(dir);
        } else {
          manualOrientation = dir;
          if (rawModel) commit(rawModel);
        }
      },
      reflow(opts = {}) {
        if (opts.clearManualOrientation) manualOrientation = null;
        if (opts.resetViewport) vp.userControlled = false;
        livingGrid.resize();
        if (!rawModel) return;
        measureViewport();
        commit(rawModel);
      },
      setSelectedKey(k) {
        selectedKey = k || null;
        if (rawModel) rawModel.selectedKey = selectedKey;
        applyHighlights();
        syncRovingTabindex();
      },
      resize() {
        livingGrid.resize();
        if (!rawModel) return;
        const { w, h } = surfaceSize();
        if (w <= 10 || h <= 10) return;
        const scaleChanged = readUIScalePref() !== lastUiScale;
        const [wc, hc] = [Math.abs(w - containerW) >= 4, Math.abs(h - viewH) >= 4];
        if (!wc && !hc && !scaleChanged) return;
        if (!wc && !scaleChanged) {
          viewH = h;
          vp.autoFitK = computeAutoFitK();
          if (!vp.userControlled) vp.k = vp.autoFitK;
          applyTransform();
          livingGrid.syncGraph({ orientation, zoom: vp.k, nodes: viewModel.nodes, pos: layout.pos });
          return renderControls();
        }
        commit(rawModel);
      },
      focusNode(key) {
        if (!findNode(key) && rawModel) {
          const holder = viewModel.nodes.find((c) => c.shape === 'cluster' && (c.children || []).includes(key));
          if (holder) {
            expandedClusters.add(holder.key);
            commit(rawModel);
          }
        }
        const box = layout.pos.get(key);
        if (!box) return;
        centerOnBox(box);
        renderControls();
      },
    };
  }
  N.graph = {
    createGraphController, extractTaskDeps, computeTaskRecoveryLineage, populateModelBadge, humanizeTaskTitle,
    optionCScaleMetrics, computeLayout, denseCardMetrics,
    getLivingAsciiAtlas, normalizeGraphBgTexture, getGraphBgTexture, setGraphBgTexture,
  };
})(window);
