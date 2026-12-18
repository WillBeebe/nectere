/* 06_workspace_graph.js — Dual-layout Workspace Constellation Graph (Portals + Metro Matrix) */
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const SVG_NS = 'http://www.w3.org/2000/svg';


  const FALLBACK_ELEMENT_KEYS = ['ti', 'kr', 'ar', 'xe', 'c', 'b', 'si', 'ga', 'he', 'li', 'h', 'ne'];

  const FALLBACK_PLASMA = {
    ti: { z: 22, shells: 2, colors: ['#38bdf8', '#818cf8', '#e0f2fe'] },
    kr: { z: 36, shells: 2, colors: ['#a78bfa', '#c084fc', '#f3e8ff'] },
    ar: { z: 18, shells: 2, colors: ['#22d3ee', '#38bdf8', '#cffafe'] },
    xe: { z: 54, shells: 2, colors: ['#60a5fa', '#6366f1', '#dbeafe'] },
    c: { z: 6, shells: 1, colors: ['#34d399', '#10b981', '#d1fae5'] },
    b: { z: 5, shells: 1, colors: ['#f59e0b', '#fbbf24', '#fef3c7'] },
    si: { z: 14, shells: 2, colors: ['#2dd4bf', '#14b8a6', '#ccfbf1'] },
    ga: { z: 31, shells: 2, colors: ['#f472b6', '#ec4899', '#fce7f3'] },
    he: { z: 2, shells: 1, colors: ['#fde047', '#facc15', '#fef9c3'] },
    li: { z: 3, shells: 1, colors: ['#fb7185', '#f43f5e', '#ffe4e6'] },
    h: { z: 1, shells: 1, colors: ['#93c5fd', '#60a5fa', '#eff6ff'] },
    ne: { z: 10, shells: 2, colors: ['#fb923c', '#f97316', '#ffedd5'] },
    'pro-next': { z: 74, shells: 2, colors: ['#818cf8', '#a855f7', '#ede9fe'] },
    'flash-next': { z: 15, shells: 2, colors: ['#38bdf8', '#22d3ee', '#e0f2fe'] },
    'flash-lite': { z: 3, shells: 1, colors: ['#2dd4bf', '#34d399', '#ccfbf1'] },
    '3p': { z: 46, shells: 2, colors: ['#f59e0b', '#f97316', '#fef3c7'] },
  };

  const ELEMENT_SYMBOLS = {
    ti: 'Ti',
    kr: 'Kr',
    ar: 'Ar',
    xe: 'Xe',
    c: 'C',
    b: 'B',
    si: 'Si',
    ga: 'Ga',
    he: 'He',
    li: 'Li',
    h: 'H',
    ne: 'Ne',
    'pro-next': 'Pr',
    'flash-next': 'Fl',
    'flash-lite': 'Lt',
    '3p': '3P',
  };

  function safeNum(val, fallback = 0) {
    const n = Number(val);
    return Number.isFinite(n) ? n : fallback;
  }

  function clamp(val, lo, hi) {
    const n = safeNum(val, lo);
    return Math.min(hi, Math.max(lo, n));
  }

  function hashStr(input) {
    const str = String(input || '');
    let h = 2166136261;
    for (let i = 0; i < str.length; i += 1) {
      h ^= str.charCodeAt(i);
      h = Math.imul(h, 16777619);
    }
    return h >>> 0;
  }

  function trimText(value, maxChars) {
    const clean = String(value ?? '').replace(/\s+/g, ' ').trim();
    if (!clean) return '';
    if (maxChars > 0 && clean.length > maxChars) {
      return N.fmt?.trim ? N.fmt.trim(clean, maxChars) : (clean.slice(0, Math.max(1, maxChars - 1)) + '…');
    }
    return clean;
  }

  function formatTok(tokens) {
    const n = Math.max(0, Math.round(safeNum(tokens, 0)));
    if (N.fmt?.formatTokens) return N.fmt.formatTokens(n);
    if (n >= 1000000) return `${(n / 1000000).toFixed(1)}M`;
    if (n >= 1000) return `${(n / 1000).toFixed(1)}k`;
    return String(n);
  }

  function formatPct(pct) {
    return `${clamp(Math.round(safeNum(pct, 0)), 0, 100)}%`;
  }

  function svgNode(tag, attrs, text) {
    if (N.dom?.svgEl) return N.dom.svgEl(tag, attrs, text);
    const el = root.document.createElementNS(SVG_NS, tag);
    if (attrs && typeof attrs === 'object') {
      for (const [k, v] of Object.entries(attrs)) {
        if (v !== undefined && v !== null && v !== false) {
          el.setAttribute(k, v === true ? '' : String(v));
        }
      }
    }
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
  }

  function htmlNode(tag, attrs, text) {
    const el = root.document.createElement(tag);
    if (attrs && typeof attrs === 'object') {
      for (const [k, v] of Object.entries(attrs)) {
        if (v !== undefined && v !== null && v !== false) {
          el.setAttribute(k, v === true ? '' : String(v));
        }
      }
    }
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
  }

  function clearChildren(el) {
    if (!el) return;
    if (typeof el.removeChild === 'function') {
      while (el.firstChild) el.removeChild(el.firstChild);
    }
    el.innerHTML = '';
  }

  function resolveStatusStyle(rawStatus) {
    const taskObj = (rawStatus && typeof rawStatus === 'object')
      ? rawStatus
      : { status: String(rawStatus || '') };
    const bucket = N.fmt?.taskBucket ? N.fmt.taskBucket(taskObj) : '';
    const rawLower = String(taskObj.status || '').trim().toLowerCase();
    const st = (bucket && bucket !== 'pending') ? bucket : rawLower;
    if (st === 'ok' || st === 'accepted' || st === 'completed' || st === 'done' || st === 'settled') {
      return { key: 'done', color: '#34d399', tint: 'rgba(52, 211, 153, 0.16)', text: '#a7f3d0', label: 'Done' };
    }
    if (st === 'running' || st === 'active' || st === 'claimed' || st === 'in_progress' || st === 'working' || st === 'leased') {
      return { key: 'active', color: '#60a5fa', tint: 'rgba(96, 165, 250, 0.18)', text: '#bfdbfe', label: 'Active' };
    }
    if (st === 'waiting_hold' || st === 'hold' || st === 'paused') {
      return { key: 'waiting_hold', color: '#eab308', tint: 'rgba(234, 179, 8, 0.16)', text: '#fef08a', label: 'On hold' };
    }
    if (st === 'blocked' || st === 'incomplete') {
      return { key: 'blocked', color: '#f59e0b', tint: 'rgba(245, 158, 11, 0.18)', text: '#fde68a', label: 'Blocked' };
    }
    if (st === 'waiting' || st === 'reported' || st === 'reviewed' || st === 'waiting_gate' || st === 'parked') {
      return { key: 'waiting', color: '#fbbf24', tint: 'rgba(251, 191, 36, 0.16)', text: '#fde68a', label: 'Waiting' };
    }
    if (st === 'failed' || st === 'rejected' || st === 'breached' || st === 'error' || st === 'failed_safely' || st === 'specification_defect_reported') {
      return { key: 'failed', color: '#f87171', tint: 'rgba(248, 113, 113, 0.18)', text: '#fecaca', label: 'Issue' };
    }
    if (st === 'skipped' || st === 'cancelled' || st === 'pruned' || st === 'superseded' || st === 'bypassed') {
      const lbl = N.fmt?.formatStatusLabel ? N.fmt.formatStatusLabel(st) : 'Skipped';
      const color = st === 'superseded' ? '#4b8a8e' : '#64748b';
      return { key: 'pending', color, tint: 'rgba(100, 116, 139, 0.16)', text: '#cbd5e1', label: lbl };
    }
    return { key: 'pending', color: '#94a3b8', tint: 'rgba(148, 163, 184, 0.14)', text: '#cbd5e1', label: 'Pending' };
  }

  function resolveSwarmElement(swarm) {
    const liveTable = (N.fmt && N.fmt.ELEMENT_PLASMA) ? N.fmt.ELEMENT_PLASMA : FALLBACK_PLASMA;
    let key = String(swarm?.element_key || '').trim().toLowerCase();
    if (key && !liveTable[key] && N.fmt?.ELEMENT_MODEL_MAP?.[key]?.key) {
      key = N.fmt.ELEMENT_MODEL_MAP[key].key;
    }
    if (!key || !liveTable[key]) {
      const model = String(swarm?.dominant_model || '').trim().toLowerCase();
      if (model && N.fmt?.resolveModelBadge) {
        const resolved = N.fmt.resolveModelBadge(model, null, 'elements');
        const rawKey = (resolved?.key === 'flash-next' && resolved?.tone === 'lite')
          ? 'flash-lite'
          : (resolved?.element || resolved?.key || '');
        const elKey = String(rawKey).trim().toLowerCase();
        if (elKey && liveTable[elKey]) key = elKey;
      }
      if ((!key || !liveTable[key]) && model) {
        if (model.includes('flash-lite') || model.includes('lite')) key = 'flash-lite';
        else if (model.includes('flash')) key = 'flash-next';
        else if (model.includes('pro')) key = 'pro-next';
        else if (model.includes('claude') || model.includes('gpt') || model.includes('sonnet') || model.includes('opus')) key = '3p';
      }
    }
    if (!key || !liveTable[key]) {
      const seed = swarm?.swarm_id || swarm?.title || 'swarm';
      key = FALLBACK_ELEMENT_KEYS[hashStr(seed) % FALLBACK_ELEMENT_KEYS.length];
    }
    const spec = liveTable[key] || FALLBACK_PLASMA[key] || FALLBACK_PLASMA.ti;
    const rawColors = Array.isArray(spec.colors) ? spec.colors : [];
    const c1 = rawColors[0] || '#38bdf8';
    const c2 = rawColors[1] || c1;
    const core = rawColors[2] || '#e0f2fe';
    const shellCount = Array.isArray(spec.shells)
      ? clamp(spec.shells.length, 1, 3)
      : clamp(safeNum(spec.shells, 2), 1, 3);
    const badgeInfo = N.fmt?.ELEMENT_MODEL_MAP?.[key];
    const symbol = badgeInfo?.symbol || ELEMENT_SYMBOLS[key] || trimText(key.slice(0, 2), 2).toUpperCase() || 'Ti';
    return {
      key,
      symbol,
      z: safeNum(spec.z, 22),
      shells: shellCount,
      colors: [c1, c2, core],
    };
  }

  function buildOrbGroup(cx, cy, radius, elem) {
    const g = svgNode('g', { class: 'ws-el-orb', 'data-ws-element': elem.key });
    g.appendChild(svgNode('circle', {
      cx,
      cy,
      r: radius + 4,
      fill: elem.colors[0],
      'fill-opacity': 0.16,
      stroke: elem.colors[1],
      'stroke-opacity': 0.38,
      'stroke-width': 1,
    }));
    const rx = (radius + 1.5).toFixed(1);
    const ry = Math.max(5, radius * 0.48).toFixed(1);
    g.appendChild(svgNode('ellipse', {
      cx,
      cy,
      rx,
      ry,
      fill: 'none',
      stroke: elem.colors[0],
      'stroke-opacity': 0.55,
      'stroke-width': 1.2,
      transform: `rotate(-28 ${cx} ${cy})`,
    }));
    if (elem.shells > 1) {
      g.appendChild(svgNode('ellipse', {
        cx,
        cy,
        rx,
        ry,
        fill: 'none',
        stroke: elem.colors[1],
        'stroke-opacity': 0.45,
        'stroke-width': 1,
        transform: `rotate(32 ${cx} ${cy})`,
      }));
    }
    g.appendChild(svgNode('circle', {
      cx,
      cy,
      r: Math.max(10, radius - 4),
      fill: elem.colors[0],
      'fill-opacity': 0.28,
      stroke: elem.colors[2],
      'stroke-opacity': 0.85,
      'stroke-width': 1.4,
    }));
    g.appendChild(svgNode('text', {
      x: cx,
      y: cy + 4,
      'text-anchor': 'middle',
      fill: elem.colors[2],
      'font-size': 12,
      'font-weight': 700,
    }, elem.symbol));
    return g;
  }

  function buildDiveButton(x, y, swarmId) {
    const btn = svgNode('g', {
      class: 'ws-dive-btn',
      'data-ws-dive-swarm': swarmId,
      role: 'button',
      tabindex: '0',
      'aria-label': `Open swarm ${swarmId}`,
    });
    btn.appendChild(svgNode('rect', {
      x,
      y,
      width: 78,
      height: 28,
      rx: 14,
      class: 'ws-dive-btn-bg',
    }));
    btn.appendChild(svgNode('text', {
      x: x + 39,
      y: y + 18,
      'text-anchor': 'middle',
      class: 'ws-dive-btn-label',
      'font-size': 12,
      'font-weight': 600,
    }, 'Open ↗'));
    return btn;
  }

  const CROWN_ORDER = [
    { key: 'done', color: '#34d399' },
    { key: 'active', color: '#60a5fa' },
    { key: 'waiting', color: '#fbbf24' },
    { key: 'waiting_hold', color: '#eab308' },
    { key: 'blocked', color: '#f59e0b' },
    { key: 'failed', color: '#f87171' },
    { key: 'pending', color: 'rgba(148, 163, 184, 0.34)' },
  ];

  function computeCrownCounts(swarm) {
    const nodes = swarm.nodes || [];
    const counts = { done: 0, active: 0, waiting: 0, waiting_hold: 0, blocked: 0, failed: 0, pending: 0 };
    if (nodes.length > 0) {
      for (const n of nodes) {
        const st = resolveStatusStyle(n.status).key;
        counts[st] = (counts[st] || 0) + 1;
      }
    } else if (swarm.total_tasks > 0) {
      const done = clamp(swarm.done_tasks, 0, swarm.total_tasks);
      const act = swarm.active_agents > 0 ? Math.min(swarm.total_tasks - done, swarm.active_agents) : 0;
      counts.done = done;
      counts.active = act;
      counts.pending = Math.max(0, swarm.total_tasks - done - act);
    } else {
      const pct = clamp(swarm.effective_pct, 0, 100);
      counts.done = pct;
      counts.pending = 100 - pct;
    }
    return counts;
  }

  function renderCrownSlices(segWrap, x, y, width, height, swarm) {
    const counts = computeCrownCounts(swarm);
    const total = counts.done + counts.active + counts.waiting + counts.waiting_hold + counts.blocked + counts.failed + counts.pending;
    clearChildren(segWrap);
    if (total <= 0) return;
    let cursor = x;
    const gap = 1.5;
    const activeSlices = CROWN_ORDER.filter((o) => counts[o.key] > 0);
    activeSlices.forEach((slice, idx) => {
      const ratio = counts[slice.key] / total;
      const isLast = idx === activeSlices.length - 1;
      const rawW = ratio * width;
      const segW = Math.max(2, isLast ? (x + width - cursor) : (rawW - (activeSlices.length > 1 ? gap : 0)));
      segWrap.appendChild(svgNode('rect', {
        x: cursor.toFixed(1),
        y,
        width: Math.max(1, segW).toFixed(1),
        height,
        fill: slice.color,
      }));
      cursor += rawW;
    });
  }

  function buildProgressCrown(x, y, width, height, swarm, clipId) {
    const g = svgNode('g', { class: 'ws-portal-crown' });
    g.appendChild(svgNode('rect', {
      x,
      y,
      width,
      height,
      rx: Math.max(2, height / 2),
      fill: 'rgba(148, 163, 184, 0.16)',
    }));
    const defs = svgNode('defs');
    const cp = svgNode('clipPath', { id: clipId });
    cp.appendChild(svgNode('rect', { x, y, width, height, rx: Math.max(2, height / 2) }));
    defs.appendChild(cp);
    g.appendChild(defs);

    const segWrap = svgNode('g', { 'clip-path': `url(#${clipId})` });
    renderCrownSlices(segWrap, x, y, width, height, swarm);
    g.appendChild(segWrap);
    g._wsCrownMeta = { segWrap, x, y, width, height, sig: '' };
    return g;
  }

  function updateProgressCrown(g, swarm) {
    const m = g?._wsCrownMeta;
    if (!m || !swarm) return;
    renderCrownSlices(m.segWrap, m.x, m.y, m.width, m.height, swarm);
  }

  function normalizeWorkspaceGraph(raw) {
    const src = (raw && typeof raw === 'object') ? raw : {};
    const wsKey = String(src.ws_key || src.wsKey || '').trim();
    const fallbackName = wsKey && N.fmt?.shortWorkspaceName ? N.fmt.shortWorkspaceName(wsKey) : wsKey;
    const repoName = String(src.repo_name || src.repoName || fallbackName || 'Workspace').trim();

    const rawSwarms = Array.isArray(src.swarms) ? src.swarms : [];
    const swarms = [];
    for (const s of rawSwarms) {
      if (!s || !s.swarm_id) continue;
      const nodes = (Array.isArray(s.nodes) ? s.nodes : [])
        .filter((n) => n && n.name)
        .map((n) => ({
          name: String(n.name),
          label: String(n.label || n.name),
          status: String(n.status || 'pending'),
          assignee: String(n.assignee || ''),
          host: String(n.host || ''),
          wave: Math.max(0, Math.round(safeNum(n.wave, 0))),
          depends_on: Array.isArray(n.depends_on) ? n.depends_on.map(String).filter(Boolean) : [],
          generation: Math.max(0, Math.round(safeNum(n.generation, 0))),
          owned_paths: Array.isArray(n.owned_paths) ? n.owned_paths.map(String).filter(Boolean) : [],
        }));

      const edgeSet = new Set();
      const edges = [];
      for (const e of (Array.isArray(s.edges) ? s.edges : [])) {
        if (!e || !e.from || !e.to) continue;
        const key = `${e.from}->${e.to}`;
        if (!edgeSet.has(key)) {
          edgeSet.add(key);
          edges.push({ from: String(e.from), to: String(e.to) });
        }
      }
      for (const n of nodes) {
        for (const dep of n.depends_on) {
          const key = `${dep}->${n.name}`;
          if (!edgeSet.has(key)) {
            edgeSet.add(key);
            edges.push({ from: dep, to: n.name });
          }
        }
      }

      const normSwarm = {
        swarm_id: String(s.swarm_id),
        parent_swarm_id: String(s.parent_swarm_id || ''),
        title: String(s.title || s.swarm_id),
        goal: String(s.goal || ''),
        status: String(s.status || 'active'),
        branch: String(s.branch || ''),
        isolated_worktree: Boolean(s.isolated_worktree),
        active_agents: Math.max(0, Math.round(safeNum(s.active_agents, 0))),
        total_agents: Math.max(0, Math.round(safeNum(s.total_agents, 0))),
        effective_pct: clamp(Math.round(safeNum(s.effective_pct, 0)), 0, 100),
        done_tasks: Math.max(0, Math.round(safeNum(s.done_tasks, 0))),
        total_tasks: Math.max(0, Math.round(safeNum(s.total_tasks, nodes.length))),
        total_tokens: Math.max(0, Math.round(safeNum(s.total_tokens, 0))),
        dominant_model: String(s.dominant_model || ''),
        element_key: String(s.element_key || ''),
        updated_at: String(s.updated_at || ''),
        nodes,
        edges,
      };
      normSwarm.element = resolveSwarmElement(normSwarm);
      swarms.push(normSwarm);
    }

    const links = (Array.isArray(src.links) ? src.links : [])
      .filter((l) => l && l.from && l.to)
      .map((l) => ({
        from: String(l.from),
        to: String(l.to),
        kind: String(l.kind || 'bus').toLowerCase(),
        intent: String(l.intent || ''),
        label: String(l.label || ''),
        paths: Array.isArray(l.paths) ? l.paths.map(String).filter(Boolean) : [],
        seq: Math.max(0, Math.round(safeNum(l.seq, 0))),
        body: String(l.body || ''),
      }));

    const overlaps = (Array.isArray(src.overlaps) ? src.overlaps : [])
      .filter((o) => o && o.path)
      .map((o) => ({
        path: String(o.path),
        owners: Array.isArray(o.owners) ? o.owners.map(String).filter(Boolean) : [],
        seq: Math.max(0, Math.round(safeNum(o.seq, 0))),
        body: String(o.body || ''),
      }));

    const solos = (Array.isArray(src.solos) ? src.solos : [])
      .filter((s) => s && (s.session_id || s.conv_id || s.label))
      .map((s) => {
        const sid = String(s.session_id || '').trim();
        const cid = String(s.conv_id || '').trim();
        return {
          session_id: sid || cid,
          conv_id: cid,
          label: String(s.label || sid || cid || 'Solo Session'),
          branch: String(s.branch || ''),
          goal: String(s.goal || ''),
          claimed_paths: Array.isArray(s.claimed_paths) ? s.claimed_paths.map(String).filter(Boolean) : [],
        };
      });

    const remotes = (Array.isArray(src.remotes) ? src.remotes : [])
      .filter((r) => r && (r.session_id || r.full_session_id || r.host_label))
      .map((r) => {
        const sid = String(r.session_id || '').trim();
        const pfx = String(r.peer_prefix || '').trim();
        const full = String(r.full_session_id || '').trim() || (pfx && sid ? `peer:${pfx}:${sid}` : sid);
        return {
          session_id: sid || full,
          full_session_id: full,
          peer_prefix: pfx,
          host_label: String(r.host_label || 'remote'),
          title: String(r.title || sid || full || 'Remote Peer'),
          branch: String(r.branch || ''),
          kind: String(r.kind || 'remote'),
        };
      });

    return {
      wsKey,
      repoName,
      branch: String(src.branch || ''),
      headSha: String(src.head_sha || ''),
      version: Math.max(0, Math.round(safeNum(src.version, 0))),
      busSeq: Math.max(0, Math.round(safeNum(src.bus_seq, 0))),
      dirtyUnmerged: Boolean(src.dirty_unmerged),
      generatedAt: String(src.generated_at || ''),
      swarms,
      links,
      overlaps,
      solos,
      remotes,
    };
  }

  function computeFocusState(model, focusId) {
    const cleanFocus = String(focusId || '').trim();
    if (!cleanFocus) {
      return { hasFocus: false, focusId: '', activeSwarms: new Set(), activeLinks: new Set() };
    }
    const knownSwarms = new Set(model.swarms.map((s) => s.swarm_id));
    if (!knownSwarms.has(cleanFocus)) {
      return { hasFocus: false, focusId: '', activeSwarms: new Set(), activeLinks: new Set() };
    }
    const activeSwarms = new Set([cleanFocus]);
    const activeLinks = new Set();
    model.links.forEach((lnk, idx) => {
      if (lnk.from === cleanFocus || lnk.to === cleanFocus) {
        activeLinks.add(idx);
        activeSwarms.add(lnk.from);
        activeSwarms.add(lnk.to);
      }
    });
    return { hasFocus: true, focusId: cleanFocus, activeSwarms, activeLinks };
  }

  const MINI_DAG_TASK_CAP = 24;
  const MINI_DAG_EMPTY_H = 52;
  const MINI_DAG_SUMMARY_H = 106;
  const MINI_DAG_HEADER_H = 22;
  const MINI_DAG_CARD_H = 44;
  const MINI_DAG_ROW_GAP = 10;

  function groupNodesByWave(nodes) {
    const byWave = new Map();
    for (const node of nodes) {
      const w = node.wave;
      let list = byWave.get(w);
      if (!list) {
        list = [];
        byWave.set(w, list);
      }
      list.push(node);
    }
    const waves = Array.from(byWave.keys()).sort((a, b) => a - b);
    return { byWave, waves };
  }

  function measureMiniDagHeight(swarm) {
    const nodes = swarm?.nodes || [];
    if (!nodes.length) return MINI_DAG_EMPTY_H;
    if (nodes.length > MINI_DAG_TASK_CAP) return MINI_DAG_SUMMARY_H;
    const waveCounts = new Map();
    let maxRows = 1;
    for (const node of nodes) {
      const w = node.wave;
      const c = (waveCounts.get(w) || 0) + 1;
      waveCounts.set(w, c);
      if (c > maxRows) maxRows = c;
    }
    return MINI_DAG_HEADER_H + maxRows * MINI_DAG_CARD_H + Math.max(0, maxRows - 1) * MINI_DAG_ROW_GAP;
  }

  function renderNestedMiniDag(swarm, originX, originY, innerW) {
    const g = svgNode('g', { class: 'ws-mini-dag' });
    if (!swarm.nodes.length) {
      const hint = swarm.goal ? trimText(swarm.goal, 64) : 'No task graph emitted yet';
      g.appendChild(svgNode('rect', {
        x: originX,
        y: originY,
        width: innerW,
        height: 48,
        rx: 10,
        class: 'ws-mini-empty-box',
      }));
      g.appendChild(svgNode('text', {
        x: originX + 14,
        y: originY + 29,
        class: 'ws-svg-muted',
        'font-size': 12,
      }, hint));
      return { group: g, height: MINI_DAG_EMPTY_H };
    }

    const { byWave, waves } = groupNodesByWave(swarm.nodes);
    const waveCount = waves.length;

    if (swarm.nodes.length > MINI_DAG_TASK_CAP) {
      const boxH = MINI_DAG_SUMMARY_H - 6;
      g.appendChild(svgNode('rect', {
        x: originX,
        y: originY,
        width: innerW,
        height: boxH,
        rx: 10,
        class: 'ws-mini-empty-box',
      }));
      const counts = { done: 0, active: 0, blocked: 0, failed: 0, waiting: 0, pending: 0 };
      for (const n of swarm.nodes) {
        const k = resolveStatusStyle(n.status).key;
        if (k === 'done') counts.done += 1;
        else if (k === 'active') counts.active += 1;
        else if (k === 'blocked') counts.blocked += 1;
        else if (k === 'failed') counts.failed += 1;
        else if (k === 'waiting' || k === 'waiting_hold') counts.waiting += 1;
        else counts.pending += 1;
      }
      const headLine = `${swarm.nodes.length} tasks · ${waveCount} wave${waveCount === 1 ? '' : 's'} · Open ↗ for full DAG`;
      g.appendChild(svgNode('text', {
        x: originX + 12,
        y: originY + 20,
        class: 'ws-task-title',
        'font-size': 12,
        'font-weight': 600,
      }, trimText(headLine, Math.max(20, Math.floor((innerW - 24) / 6.8)))));

      const pillGap = 8;
      const pillW = 92;
      const pillH = 26;
      const maxSlots = Math.max(1, Math.min(6, Math.floor((innerW - 24 + pillGap) / (pillW + pillGap))));
      const needOverflow = waveCount > maxSlots;
      const shownWaves = needOverflow ? waves.slice(0, Math.max(1, maxSlots - 1)) : waves;
      let px = originX + 12;
      const py = originY + 32;
      for (const w of shownWaves) {
        const wNodes = byWave.get(w) || [];
        let wDone = 0;
        let wFailed = 0;
        let wBlocked = 0;
        let wActive = 0;
        for (const n of wNodes) {
          const sk = resolveStatusStyle(n.status).key;
          if (sk === 'done') wDone += 1;
          else if (sk === 'failed') wFailed += 1;
          else if (sk === 'blocked') wBlocked += 1;
          else if (sk === 'active') wActive += 1;
        }
        const stColor = wFailed ? '#f87171' : (wBlocked ? '#f59e0b' : (wActive ? '#60a5fa' : (wDone === wNodes.length ? '#34d399' : '#94a3b8')));
        g.appendChild(svgNode('rect', {
          x: px,
          y: py,
          width: pillW,
          height: pillH,
          rx: 7,
          fill: 'rgba(13, 19, 30, 0.72)',
          stroke: stColor,
          'stroke-opacity': 0.55,
          'stroke-width': 1.1,
        }));
        g.appendChild(svgNode('circle', {
          cx: px + 11,
          cy: py + pillH / 2,
          r: 3.5,
          fill: stColor,
        }));
        g.appendChild(svgNode('text', {
          x: px + 19,
          y: py + 17,
          class: 'ws-task-title',
          'font-size': 12,
          'font-weight': 600,
        }, trimText(`W${w} ${wDone}/${wNodes.length}`, 10)));
        px += pillW + pillGap;
      }
      if (needOverflow) {
        const rem = waveCount - shownWaves.length;
        const remW = Math.max(68, Math.min(pillW, originX + innerW - 12 - px));
        if (remW >= 54) {
          g.appendChild(svgNode('rect', {
            x: px,
            y: py,
            width: remW,
            height: pillH,
            rx: 7,
            fill: 'rgba(148, 163, 184, 0.12)',
            stroke: 'rgba(148, 163, 184, 0.35)',
            'stroke-width': 1,
          }));
          g.appendChild(svgNode('text', {
            x: px + remW / 2,
            y: py + 17,
            'text-anchor': 'middle',
            class: 'ws-svg-muted',
            'font-size': 12,
          }, `+${rem}W`));
        }
      }

      const statusParts = [
        `${counts.done} done`,
        counts.active ? `${counts.active} active` : '',
        counts.waiting ? `${counts.waiting} waiting` : '',
        counts.blocked ? `${counts.blocked} blocked` : '',
        counts.failed ? `${counts.failed} failed` : '',
        counts.pending ? `${counts.pending} pending` : '',
      ].filter(Boolean);
      g.appendChild(svgNode('text', {
        x: originX + 12,
        y: originY + 80,
        class: 'ws-svg-muted',
        'font-size': 12,
      }, trimText(statusParts.join(' · '), Math.max(20, Math.floor((innerW - 24) / 6.7)))));

      return { group: g, height: MINI_DAG_SUMMARY_H };
    }

    const colGap = 24;
    const colW = Math.max(148, Math.floor((innerW - Math.max(0, waveCount - 1) * colGap) / waveCount));
    const cardH = MINI_DAG_CARD_H;
    const rowGap = MINI_DAG_ROW_GAP;
    const headerH = MINI_DAG_HEADER_H;

    const nodeRects = new Map();
    let maxRows = 1;
    waves.forEach((waveNum, colIdx) => {
      const list = byWave.get(waveNum) || [];
      maxRows = Math.max(maxRows, list.length);
      const colX = originX + colIdx * (colW + colGap);
      g.appendChild(svgNode('text', {
        x: colX + 2,
        y: originY + 14,
        class: 'ws-wave-label',
        'font-size': 12,
        'font-weight': 600,
      }, `W${waveNum}`));

      list.forEach((node, rowIdx) => {
        const cardY = originY + headerH + rowIdx * (cardH + rowGap);
        nodeRects.set(node.name, {
          x: colX,
          y: cardY,
          w: colW,
          h: cardH,
          cx: colX + colW / 2,
          cy: cardY + cardH / 2,
          status: resolveStatusStyle(node.status),
        });
      });
    });

    const edgesLayer = svgNode('g', { class: 'ws-mini-edges' });
    const edgeRefs = [];
    for (const edge of swarm.edges) {
      const src = nodeRects.get(edge.from);
      const dst = nodeRects.get(edge.to);
      if (!src || !dst) continue;
      const x1 = src.x + src.w;
      const y1 = src.cy;
      const x2 = dst.x;
      const y2 = dst.cy;
      let d;
      if (x2 >= x1 + 6) {
        const mx = (x1 + x2) / 2;
        d = `M ${x1.toFixed(1)},${y1.toFixed(1)} C ${mx.toFixed(1)},${y1.toFixed(1)} ${mx.toFixed(1)},${y2.toFixed(1)} ${x2.toFixed(1)},${y2.toFixed(1)}`;
      } else {
        const loopX = Math.max(src.x + src.w, dst.x + dst.w) + 14;
        d = `M ${x1.toFixed(1)},${y1.toFixed(1)} C ${loopX.toFixed(1)},${y1.toFixed(1)} ${loopX.toFixed(1)},${y2.toFixed(1)} ${(dst.x + dst.w).toFixed(1)},${y2.toFixed(1)}`;
      }
      const pathEl = svgNode('path', {
        d,
        fill: 'none',
        stroke: src.status.color,
        'stroke-opacity': 0.55,
        'stroke-width': 1.6,
        class: 'ws-intra-edge',
      });
      edgesLayer.appendChild(pathEl);
      edgeRefs.push({ from: edge.from, el: pathEl });
    }
    g.appendChild(edgesLayer);

    const cardsLayer = svgNode('g', { class: 'ws-mini-cards' });
    const labelLimit = Math.max(12, Math.floor((colW - 26) / 6.8));
    const cardRefs = new Map();
    for (const waveNum of waves) {
      for (const node of (byWave.get(waveNum) || [])) {
        const box = nodeRects.get(node.name);
        if (!box) continue;
        const card = svgNode('g', { class: 'ws-task-card', 'data-ws-task': node.name });
        const bgEl = svgNode('rect', {
          x: box.x,
          y: box.y,
          width: box.w,
          height: box.h,
          rx: 8,
          fill: 'rgba(13, 19, 30, 0.72)',
          stroke: box.status.color,
          'stroke-opacity': 0.45,
          'stroke-width': 1.2,
          class: 'ws-task-card-bg',
        });
        card.appendChild(bgEl);
        const accentEl = svgNode('rect', {
          x: box.x,
          y: box.y + 4,
          width: 4,
          height: box.h - 8,
          rx: 2,
          fill: box.status.color,
        });
        card.appendChild(accentEl);
        const titleEl = svgNode('text', {
          x: box.x + 12,
          y: box.y + 18,
          class: 'ws-task-title',
          'font-size': 12,
          'font-weight': 600,
        }, trimText(node.label || node.name, labelLimit));
        card.appendChild(titleEl);
        const meta = node.assignee ? `@${node.assignee}` : box.status.label;
        const metaEl = svgNode('text', {
          x: box.x + 12,
          y: box.y + 35,
          fill: box.status.text,
          'font-size': 12,
        }, trimText(meta, labelLimit));
        card.appendChild(metaEl);
        cardsLayer.appendChild(card);
        cardRefs.set(node.name, { bgEl, accentEl, titleEl, metaEl, labelLimit });
      }
    }
    g.appendChild(cardsLayer);

    const height = headerH + maxRows * cardH + Math.max(0, maxRows - 1) * rowGap;
    g._wsMiniRefs = { edgeRefs, cardRefs };
    return { group: g, height };
  }

  function updateNestedMiniDag(g, swarm) {
    const refs = g?._wsMiniRefs;
    if (!refs || !swarm) return;
    const byName = new Map();
    for (const n of (swarm.nodes || [])) {
      const st = resolveStatusStyle(n.status);
      byName.set(n.name, { node: n, st });
      const card = refs.cardRefs.get(n.name);
      if (!card) continue;
      card.bgEl.setAttribute('stroke', st.color);
      card.accentEl.setAttribute('fill', st.color);
      const nextTitle = trimText(n.label || n.name, card.labelLimit);
      if (card.titleEl.textContent !== nextTitle) card.titleEl.textContent = nextTitle;
      const meta = trimText(n.assignee ? `@${n.assignee}` : st.label, card.labelLimit);
      if (card.metaEl.textContent !== meta) card.metaEl.textContent = meta;
      card.metaEl.setAttribute('fill', st.text);
    }
    for (const er of refs.edgeRefs) {
      const src = byName.get(er.from);
      if (src) er.el.setAttribute('stroke', src.st.color);
    }
  }

  function buildPeerDock(model, startX, startY, maxWidth, anchors, mountUid) {
    const dockGroup = svgNode('g', {
      class: 'ws-peer-dock',
      'data-ws-dock': 'true',
    });
    const padX = 16;
    const padY = 14;
    const headerH = 26;
    const chipH = 34;
    const chipGap = 10;
    const rowGap = 10;

    const entries = [];
    for (const s of model.solos) {
      const soloId = s.session_id || s.conv_id;
      const aliases = Array.from(new Set([s.session_id, s.conv_id].filter(Boolean)));
      entries.push({
        type: 'solo',
        id: soloId,
        aliases,
        title: s.label || 'Solo',
        sub: s.claimed_paths.length ? `${s.claimed_paths.length} path${s.claimed_paths.length === 1 ? '' : 's'}` : (s.branch || 'local'),
        raw: s,
      });
    }
    for (const r of model.remotes) {
      const remoteId = r.full_session_id || r.session_id;
      const prefixed = (r.peer_prefix && r.session_id) ? `peer:${r.peer_prefix}:${r.session_id}` : '';
      const aliases = Array.from(new Set([r.full_session_id, r.session_id, prefixed].filter(Boolean)));
      entries.push({
        type: 'remote',
        id: remoteId,
        aliases,
        title: `${r.host_label}: ${r.title}`,
        sub: r.branch || r.kind || 'remote',
        raw: r,
      });
    }
    for (const ov of model.overlaps) {
      const ovId = `ov:${ov.path}`;
      entries.push({
        type: 'overlap',
        id: ovId,
        aliases: [ovId],
        title: trimText(ov.path, 26),
        sub: `${ov.owners.length} owners`,
        raw: ov,
      });
    }

    const WS_PEER_DOCK_CAP = 24;
    const visibleEntries = entries.length > WS_PEER_DOCK_CAP ? entries.slice(0, WS_PEER_DOCK_CAP) : entries;
    const hiddenPeers = entries.length - visibleEntries.length;
    const usableW = Math.max(360, maxWidth);
    let rows = 1;
    let curX = startX + padX;
    let curY = startY + padY + headerH;
    const positioned = [];

    for (const item of visibleEntries) {
      const textMain = trimText(item.title, 26);
      const textSub = trimText(item.sub, 16);
      const chipW = clamp((textMain.length + textSub.length) * 7.1 + 48, 164, 310);
      if (curX > startX + padX && (curX + chipW) > (startX + usableW - padX)) {
        curX = startX + padX;
        curY += chipH + rowGap;
        rows += 1;
      }
      positioned.push({ item, x: curX, y: curY, w: chipW, textMain, textSub });
      if (anchors) {
        const anchorRect = {
          x: curX,
          y: curY,
          w: chipW,
          h: chipH,
          cx: curX + chipW / 2,
          cy: curY + chipH / 2,
          left: { x: curX, y: curY + chipH / 2 },
          right: { x: curX + chipW, y: curY + chipH / 2 },
          top: { x: curX + chipW / 2, y: curY },
          bottom: { x: curX + chipW / 2, y: curY + chipH },
        };
        for (const alias of (item.aliases || [item.id])) {
          if (alias && !anchors.has(alias)) {
            anchors.set(alias, anchorRect);
          }
        }
      }
      curX += chipW + chipGap;
    }
    if (hiddenPeers > 0) {
      const textMain = `+${hiddenPeers} more peers`;
      const chipW = clamp(textMain.length * 7.2 + 38, 136, 220);
      if (curX > startX + padX && (curX + chipW) > (startX + usableW - padX)) {
        curX = startX + padX;
        curY += chipH + rowGap;
        rows += 1;
      }
      positioned.push({ item: { type: 'overflow', id: 'overflow', hidden: hiddenPeers }, x: curX, y: curY, w: chipW, textMain, textSub: '' });
    }

    const contentH = entries.length > 0
      ? (padY * 2 + headerH + rows * chipH + Math.max(0, rows - 1) * rowGap)
      : (padY * 2 + headerH + 34);

    dockGroup.appendChild(svgNode('rect', {
      x: startX,
      y: startY,
      width: usableW,
      height: contentH,
      rx: 14,
      class: 'ws-dock-glass',
    }));
    const countSummary = `Peer Dock · ${model.solos.length} solo · ${model.remotes.length} remote` +
      (model.overlaps.length ? ` · ${model.overlaps.length} overlap` : '');
    dockGroup.appendChild(svgNode('text', {
      x: startX + padX,
      y: startY + padY + 15,
      class: 'ws-dock-title',
      'font-size': 12,
      'font-weight': 700,
    }, countSummary));

    if (!positioned.length) {
      dockGroup.appendChild(svgNode('text', {
        x: startX + padX,
        y: startY + padY + headerH + 20,
        class: 'ws-svg-muted',
        'font-size': 12,
      }, 'No active solo sessions or remote peers'));
      return { group: dockGroup, height: contentH, width: usableW };
    }

    positioned.forEach((p, idx) => {
      const attrs = {
        class: `ws-dock-chip is-${p.item.type}`,
        id: `${mountUid}-dock-${idx}`,
      };
      if (p.item.type === 'solo') {
        attrs['data-ws-solo-id'] = p.item.id;
        attrs['data-ws-conv-id'] = p.item.raw.conv_id || p.item.id;
      } else if (p.item.type === 'remote') {
        attrs['data-ws-remote-id'] = p.item.id;
      } else if (p.item.type === 'overflow') {
        attrs['data-ws-dock-overflow'] = String(p.item.hidden || 0);
      } else {
        attrs['data-ws-overlap-path'] = p.item.raw.path;
      }
      const chip = svgNode('g', attrs);
      const accent = p.item.type === 'overflow' ? '#94a3b8' : (p.item.type === 'overlap' ? '#f59e0b' : (p.item.type === 'remote' ? '#a78bfa' : '#38bdf8'));
      chip.appendChild(svgNode('rect', {
        x: p.x,
        y: p.y,
        width: p.w,
        height: chipH,
        rx: 10,
        class: 'ws-dock-chip-bg',
        stroke: accent,
        'stroke-opacity': 0.45,
        'stroke-width': 1.2,
      }));
      chip.appendChild(svgNode('circle', {
        cx: p.x + 14,
        cy: p.y + chipH / 2,
        r: 4,
        fill: accent,
      }));
      chip.appendChild(svgNode('text', {
        x: p.x + 24,
        y: p.y + 21,
        class: 'ws-dock-chip-text',
        'font-size': 12,
        'font-weight': 600,
      }, p.textSub ? `${p.textMain} · ${p.textSub}` : p.textMain));
      dockGroup.appendChild(chip);
    });

    return { group: dockGroup, height: contentH, width: usableW };
  }

  function buildCrossLinkArc(link, idx, srcAnchor, dstAnchor, focus, mode, laneSlot, markerIds) {
    const kind = link.kind === 'overlap' ? 'overlap' : (link.kind === 'lineage' ? 'lineage' : 'bus');
    const color = kind === 'overlap' ? '#f59e0b' : (kind === 'lineage' ? '#a78bfa' : '#38bdf8');
    const dimmed = focus.hasFocus && !focus.activeLinks.has(idx);
    const active = focus.hasFocus && focus.activeLinks.has(idx);

    let x1, y1, x2, y2, cx1, cy1, cx2, cy2, midX, midY;
    if (mode === 'metro') {
      x1 = srcAnchor.right.x;
      y1 = srcAnchor.right.y;
      x2 = dstAnchor.right.x;
      y2 = dstAnchor.right.y;
      const bow = 46 + (laneSlot % 5) * 28;
      const maxX = Math.max(x1, x2) + bow;
      cx1 = maxX;
      cy1 = y1;
      cx2 = maxX;
      cy2 = y2;
      midX = 0.125 * x1 + 0.375 * cx1 + 0.375 * cx2 + 0.125 * x2;
      midY = (y1 + y2) / 2;
    } else {
      const dx = dstAnchor.cx - srcAnchor.cx;
      const dy = dstAnchor.cy - srcAnchor.cy;
      if (Math.abs(dx) >= Math.abs(dy)) {
        const rightwards = dx >= 0;
        x1 = rightwards ? srcAnchor.right.x : srcAnchor.left.x;
        y1 = srcAnchor.cy;
        x2 = rightwards ? dstAnchor.left.x : dstAnchor.right.x;
        y2 = dstAnchor.cy;
        const spread = (laneSlot % 2 === 0 ? 1 : -1) * (18 + Math.floor(laneSlot / 2) * 14);
        const mx = (x1 + x2) / 2;
        cx1 = mx;
        cy1 = y1 + spread;
        cx2 = mx;
        cy2 = y2 + spread;
      } else {
        const downwards = dy >= 0;
        x1 = srcAnchor.cx;
        y1 = downwards ? srcAnchor.bottom.y : srcAnchor.top.y;
        x2 = dstAnchor.cx;
        y2 = downwards ? dstAnchor.top.y : dstAnchor.bottom.y;
        const spread = (laneSlot % 2 === 0 ? 1 : -1) * (24 + Math.floor(laneSlot / 2) * 16);
        const my = (y1 + y2) / 2;
        cx1 = x1 + spread;
        cy1 = my;
        cx2 = x2 + spread;
        cy2 = my;
      }
      midX = 0.125 * x1 + 0.375 * cx1 + 0.375 * cx2 + 0.125 * x2;
      midY = 0.125 * y1 + 0.375 * cy1 + 0.375 * cy2 + 0.125 * y2;
    }

    const d = `M ${x1.toFixed(1)},${y1.toFixed(1)} C ${cx1.toFixed(1)},${cy1.toFixed(1)} ${cx2.toFixed(1)},${cy2.toFixed(1)} ${x2.toFixed(1)},${y2.toFixed(1)}`;
    const group = svgNode('g', {
      class: `ws-link-arc is-${kind}${active ? ' is-focused' : ''}${dimmed ? ' is-dimmed' : ''}`,
      'data-ws-link-idx': String(idx),
      'data-ws-link-kind': kind,
      'data-ws-from': link.from,
      'data-ws-to': link.to,
    });

    const haloEl = svgNode('path', {
      d,
      fill: 'none',
      stroke: color,
      'stroke-opacity': dimmed ? 0.12 : 0.22,
      'stroke-width': active ? 7 : 5,
      class: 'ws-link-halo',
    });
    group.appendChild(haloEl);

    const markerUrl = markerIds[kind] ? `url(#${markerIds[kind]})` : null;
    const flowEl = svgNode('path', {
      d,
      fill: 'none',
      stroke: color,
      'stroke-opacity': dimmed ? 0.28 : 0.92,
      'stroke-width': active ? 2.6 : 2,
      'stroke-dasharray': kind === 'lineage' ? 'none' : '8 6',
      'marker-end': markerUrl,
      class: kind === 'lineage' ? 'ws-arc-lineage' : 'ws-arc-flow',
    });
    group.appendChild(flowEl);

    const badgeRaw = link.kind === 'overlap'
      ? (link.paths.length ? `overlap: ${trimText(link.paths[0], 18)}${link.paths.length > 1 ? ` +${link.paths.length - 1}` : ''}` : (link.label || 'overlap'))
      : (link.intent || link.label || kind);
    const badgeLabel = trimText(badgeRaw, 26);
    const badgeW = clamp(badgeLabel.length * 7.2 + 20, 64, 210);
    const pill = svgNode('g', { class: 'ws-link-pill' });
    const pillBgEl = svgNode('rect', {
      x: (midX - badgeW / 2).toFixed(1),
      y: (midY - 12).toFixed(1),
      width: badgeW.toFixed(1),
      height: 24,
      rx: 12,
      fill: 'rgba(11, 16, 26, 0.92)',
      stroke: color,
      'stroke-opacity': dimmed ? 0.28 : 0.78,
      'stroke-width': 1.2,
      class: 'ws-link-pill-bg',
    });
    pill.appendChild(pillBgEl);
    pill.appendChild(svgNode('text', {
      x: midX.toFixed(1),
      y: (midY + 4).toFixed(1),
      'text-anchor': 'middle',
      fill: color,
      'font-size': 12,
      'font-weight': 600,
      class: 'ws-link-pill-text',
    }, badgeLabel));
    group.appendChild(pill);
    group._wsLinkRefs = { idx, haloEl, flowEl, pillBgEl };

    return group;
  }

  function appendArrowMarkers(svg, uid) {
    const markerIds = {
      bus: `${uid}-arrow-bus`,
      overlap: `${uid}-arrow-overlap`,
      lineage: `${uid}-arrow-lineage`,
    };
    const specs = [
      { id: markerIds.bus, color: '#38bdf8' },
      { id: markerIds.overlap, color: '#f59e0b' },
      { id: markerIds.lineage, color: '#a78bfa' },
    ];
    const defs = svgNode('defs');
    for (const sp of specs) {
      const m = svgNode('marker', {
        id: sp.id,
        viewBox: '0 0 10 10',
        refX: 8,
        refY: 5,
        markerWidth: 7,
        markerHeight: 7,
        orient: 'auto-start-reverse',
      });
      m.appendChild(svgNode('path', {
        d: 'M 0 1.5 L 9 5 L 0 8.5 z',
        fill: sp.color,
      }));
      defs.appendChild(m);
    }
    svg.appendChild(defs);
    return markerIds;
  }

  N._wsGraphInternals = {
    MINI_DAG_TASK_CAP,
    safeNum, clamp, trimText, formatTok, formatPct,
    svgNode, htmlNode, clearChildren,
    resolveStatusStyle, buildOrbGroup, buildDiveButton, buildProgressCrown, updateProgressCrown,
    normalizeWorkspaceGraph, computeFocusState,
    measureMiniDagHeight, renderNestedMiniDag, updateNestedMiniDag, buildPeerDock, buildCrossLinkArc, appendArrowMarkers,
  };
})(typeof window !== 'undefined' ? window : globalThis);
