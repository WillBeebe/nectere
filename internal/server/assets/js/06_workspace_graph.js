/* 06_workspace_graph.js — Dual-layout Workspace Constellation Graph (Portals + Metro Matrix) */
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const SVG_NS = 'http://www.w3.org/2000/svg';

  const mountMap = new WeakMap();
  let mountSeq = 0;
  let lastContainer = null;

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

  function buildProgressCrown(x, y, width, height, swarm, clipId) {
    const g = svgNode('g', { class: 'ws-portal-crown' });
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

    const total = counts.done + counts.active + counts.waiting + counts.waiting_hold + counts.blocked + counts.failed + counts.pending;
    g.appendChild(svgNode('rect', {
      x,
      y,
      width,
      height,
      rx: Math.max(2, height / 2),
      fill: 'rgba(148, 163, 184, 0.16)',
    }));
    if (total <= 0) return g;

    const defs = svgNode('defs');
    const cp = svgNode('clipPath', { id: clipId });
    cp.appendChild(svgNode('rect', { x, y, width, height, rx: Math.max(2, height / 2) }));
    defs.appendChild(cp);
    g.appendChild(defs);

    const segWrap = svgNode('g', { 'clip-path': `url(#${clipId})` });
    const order = [
      { key: 'done', color: '#34d399' },
      { key: 'active', color: '#60a5fa' },
      { key: 'waiting', color: '#fbbf24' },
      { key: 'waiting_hold', color: '#eab308' },
      { key: 'blocked', color: '#f59e0b' },
      { key: 'failed', color: '#f87171' },
      { key: 'pending', color: 'rgba(148, 163, 184, 0.34)' },
    ];
    let cursor = x;
    const gap = 1.5;
    const activeSlices = order.filter((o) => counts[o.key] > 0);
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
    g.appendChild(segWrap);
    return g;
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
      return { group: g, height: 52 };
    }

    const byWave = new Map();
    for (const node of swarm.nodes) {
      const w = node.wave;
      if (!byWave.has(w)) byWave.set(w, []);
      byWave.get(w).push(node);
    }
    const waves = Array.from(byWave.keys()).sort((a, b) => a - b);
    const waveCount = waves.length;
    const colGap = 24;
    const colW = Math.max(148, Math.floor((innerW - Math.max(0, waveCount - 1) * colGap) / waveCount));
    const cardH = 44;
    const rowGap = 10;
    const headerH = 22;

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
      edgesLayer.appendChild(svgNode('path', {
        d,
        fill: 'none',
        stroke: src.status.color,
        'stroke-opacity': 0.55,
        'stroke-width': 1.6,
        class: 'ws-intra-edge',
      }));
    }
    g.appendChild(edgesLayer);

    const cardsLayer = svgNode('g', { class: 'ws-mini-cards' });
    const labelLimit = Math.max(12, Math.floor((colW - 26) / 6.8));
    for (const waveNum of waves) {
      for (const node of (byWave.get(waveNum) || [])) {
        const box = nodeRects.get(node.name);
        if (!box) continue;
        const card = svgNode('g', { class: 'ws-task-card', 'data-ws-task': node.name });
        card.appendChild(svgNode('rect', {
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
        }));
        card.appendChild(svgNode('rect', {
          x: box.x,
          y: box.y + 4,
          width: 4,
          height: box.h - 8,
          rx: 2,
          fill: box.status.color,
        }));
        card.appendChild(svgNode('text', {
          x: box.x + 12,
          y: box.y + 18,
          class: 'ws-task-title',
          'font-size': 12,
          'font-weight': 600,
        }, trimText(node.label || node.name, labelLimit)));
        const meta = node.assignee ? `@${node.assignee}` : box.status.label;
        card.appendChild(svgNode('text', {
          x: box.x + 12,
          y: box.y + 35,
          fill: box.status.text,
          'font-size': 12,
        }, trimText(meta, labelLimit)));
        cardsLayer.appendChild(card);
      }
    }
    g.appendChild(cardsLayer);

    const height = headerH + maxRows * cardH + Math.max(0, maxRows - 1) * rowGap;
    return { group: g, height };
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

    const usableW = Math.max(360, maxWidth);
    let rows = 1;
    let curX = startX + padX;
    let curY = startY + padY + headerH;
    const positioned = [];

    for (const item of entries) {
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
      } else {
        attrs['data-ws-overlap-path'] = p.item.raw.path;
      }
      const chip = svgNode('g', attrs);
      const accent = p.item.type === 'overlap' ? '#f59e0b' : (p.item.type === 'remote' ? '#a78bfa' : '#38bdf8');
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
      }, `${p.textMain} · ${p.textSub}`));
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
      'data-ws-link-kind': kind,
      'data-ws-from': link.from,
      'data-ws-to': link.to,
    });

    group.appendChild(svgNode('path', {
      d,
      fill: 'none',
      stroke: color,
      'stroke-opacity': dimmed ? 0.12 : 0.22,
      'stroke-width': active ? 7 : 5,
      class: 'ws-link-halo',
    }));

    const markerUrl = markerIds[kind] ? `url(#${markerIds[kind]})` : null;
    group.appendChild(svgNode('path', {
      d,
      fill: 'none',
      stroke: color,
      'stroke-opacity': dimmed ? 0.28 : 0.92,
      'stroke-width': active ? 2.6 : 2,
      'stroke-dasharray': kind === 'lineage' ? 'none' : '8 6',
      'marker-end': markerUrl,
      class: kind === 'lineage' ? 'ws-arc-lineage' : 'ws-arc-flow',
    }));

    const badgeRaw = link.kind === 'overlap'
      ? (link.paths.length ? `overlap: ${trimText(link.paths[0], 18)}${link.paths.length > 1 ? ` +${link.paths.length - 1}` : ''}` : (link.label || 'overlap'))
      : (link.intent || link.label || kind);
    const badgeLabel = trimText(badgeRaw, 26);
    const badgeW = clamp(badgeLabel.length * 7.2 + 20, 64, 210);
    const pill = svgNode('g', { class: 'ws-link-pill' });
    pill.appendChild(svgNode('rect', {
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
    }));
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

  function buildPortalsScene(world, model, focus, viewportW, uid, markerIds) {
    const swarms = model.swarms;
    const cols = (swarms.length > 1 && viewportW >= 820) ? 2 : 1;
    const margin = 32;
    const colGap = 88;
    const rowGap = 68;
    const headerH = 72;
    const padX = 18;
    const padBottom = 18;

    const prepared = swarms.map((sw, idx) => {
      const waveSet = new Set(sw.nodes.map((n) => n.wave));
      const waveCount = Math.max(1, waveSet.size);
      const minForWaves = padX * 2 + waveCount * 156 + Math.max(0, waveCount - 1) * 24;
      const baseW = cols === 1 ? clamp(viewportW - margin * 2, 460, 740) : 480;
      const cardW = Math.max(baseW, minForWaves);
      const mini = renderNestedMiniDag(sw, 0, 0, cardW - padX * 2);
      const cardH = headerH + mini.height + padBottom;
      return { sw, idx, cardW, cardH, mini };
    });

    const colWidths = new Array(cols).fill(480);
    prepared.forEach((p, idx) => {
      const col = idx % cols;
      colWidths[col] = Math.max(colWidths[col], p.cardW);
    });

    const rowCount = Math.ceil(prepared.length / cols);
    const rowHeights = new Array(rowCount).fill(0);
    prepared.forEach((p, idx) => {
      const row = Math.floor(idx / cols);
      rowHeights[row] = Math.max(rowHeights[row], p.cardH);
    });

    const colX = [];
    let accX = margin;
    for (let c = 0; c < cols; c += 1) {
      colX.push(accX);
      accX += colWidths[c] + colGap;
    }
    const rowY = [];
    let accY = margin;
    for (let r = 0; r < rowCount; r += 1) {
      rowY.push(accY);
      accY += rowHeights[r] + rowGap;
    }

    const anchors = new Map();
    const portalLayer = svgNode('g', { class: 'ws-portals-layer' });

    prepared.forEach((item, idx) => {
      const sw = item.sw;
      const col = idx % cols;
      const row = Math.floor(idx / cols);
      const x = colX[col];
      const y = rowY[row];
      const w = colWidths[col];
      const h = rowHeights[row];
      const isFocused = focus.focusId === sw.swarm_id;
      const isDimmed = focus.hasFocus && !focus.activeSwarms.has(sw.swarm_id);

      anchors.set(sw.swarm_id, {
        x,
        y,
        w,
        h,
        cx: x + w / 2,
        cy: y + h / 2,
        left: { x, y: y + h / 2 },
        right: { x: x + w, y: y + h / 2 },
        top: { x: x + w / 2, y },
        bottom: { x: x + w / 2, y: y + h },
      });

      const portal = svgNode('g', {
        class: `ws-portal-card${isFocused ? ' is-focused' : ''}${isDimmed ? ' is-dimmed' : ''}`,
        'data-ws-portal-swarm': sw.swarm_id,
      });

      portal.appendChild(svgNode('rect', {
        x,
        y,
        width: w,
        height: h,
        rx: 16,
        class: 'ws-portal-glass',
        stroke: isFocused ? sw.element.colors[0] : 'rgba(148, 163, 184, 0.28)',
        'stroke-width': isFocused ? 2 : 1.2,
      }));

      portal.appendChild(buildProgressCrown(x + 12, y + 8, w - 24, 6, sw, `${uid}-crown-${idx}`));
      portal.appendChild(buildOrbGroup(x + 36, y + 40, 18, sw.element));

      const titleLimit = Math.max(16, Math.floor((w - 178) / 8.2));
      portal.appendChild(svgNode('text', {
        x: x + 64,
        y: y + 36,
        class: 'ws-portal-title',
        'font-size': 15,
        'font-weight': 700,
      }, trimText(sw.title, titleLimit)));

      const metaParts = [
        formatPct(sw.effective_pct),
        `${sw.done_tasks}/${sw.total_tasks} tasks`,
        `${sw.active_agents}/${sw.total_agents} ag`,
        formatTok(sw.total_tokens),
      ];
      if (sw.branch) metaParts.push(trimText(sw.branch, 18));
      const metaLimit = Math.max(24, Math.floor((w - 176) / 6.8));
      portal.appendChild(svgNode('text', {
        x: x + 64,
        y: y + 56,
        class: 'ws-portal-meta',
        'font-size': 12,
      }, trimText(metaParts.join(' · '), metaLimit)));

      portal.appendChild(buildDiveButton(x + w - 94, y + 24, sw.swarm_id));

      const miniWrap = renderNestedMiniDag(sw, x + padX, y + headerH, w - padX * 2);
      portal.appendChild(miniWrap.group);
      portalLayer.appendChild(portal);
    });

    const totalGridW = accX - colGap - margin;
    const dockW = Math.max(520, totalGridW);
    const dockStartY = swarms.length ? (accY - rowGap + 34) : margin;
    const dock = buildPeerDock(model, margin, dockStartY, dockW, anchors, uid);

    const linksLayer = svgNode('g', { class: 'ws-links-layer' });
    const pairSlots = new Map();
    model.links.forEach((lnk, idx) => {
      const src = anchors.get(lnk.from);
      const dst = anchors.get(lnk.to);
      if (!src || !dst || lnk.from === lnk.to) return;
      const pairKey = [lnk.from, lnk.to].sort().join('\0');
      const slot = pairSlots.get(pairKey) || 0;
      pairSlots.set(pairKey, slot + 1);
      linksLayer.appendChild(buildCrossLinkArc(lnk, idx, src, dst, focus, 'portals', slot, markerIds));
    });

    world.appendChild(linksLayer);
    world.appendChild(portalLayer);
    world.appendChild(dock.group);

    return {
      width: Math.max(totalGridW + margin * 2, dock.width + margin * 2),
      height: dockStartY + dock.height + margin,
    };
  }

  function buildMetroScene(world, model, focus, viewportW, uid, markerIds) {
    const swarms = model.swarms;
    let maxWave = 0;
    for (const sw of swarms) {
      for (const n of sw.nodes) maxWave = Math.max(maxWave, n.wave);
    }
    const waveCols = maxWave + 1;
    const margin = 28;
    const railW = 264;
    const railGap = 18;
    const colW = 192;
    const colGap = 20;
    const headerH = 44;
    const rowGap = 16;
    const pillH = 34;
    const pillGap = 8;
    const lanePadY = 14;

    const matrixLeft = margin + railW + railGap;
    const matrixWidth = Math.max(colW, waveCols * colW + Math.max(0, waveCols - 1) * colGap);
    const laneTotalW = railW + railGap + matrixWidth;

    const headerGroup = svgNode('g', { class: 'ws-metro-header' });
    headerGroup.appendChild(svgNode('rect', {
      x: margin,
      y: margin,
      width: laneTotalW,
      height: headerH,
      rx: 10,
      class: 'ws-metro-header-bg',
    }));
    headerGroup.appendChild(svgNode('text', {
      x: margin + 14,
      y: margin + 27,
      class: 'ws-metro-col-title',
      'font-size': 12,
      'font-weight': 700,
    }, `SWARMS (${swarms.length})`));

    for (let w = 0; w < waveCols; w += 1) {
      const cx = matrixLeft + w * (colW + colGap);
      headerGroup.appendChild(svgNode('text', {
        x: cx + colW / 2,
        y: margin + 27,
        'text-anchor': 'middle',
        class: 'ws-metro-col-title',
        'font-size': 12,
        'font-weight': 700,
      }, `WAVE ${w}`));
    }

    const rowLayouts = [];
    let curY = margin + headerH + 14;
    for (const sw of swarms) {
      const byWave = new Map();
      let maxInWave = 1;
      for (const n of sw.nodes) {
        if (!byWave.has(n.wave)) byWave.set(n.wave, []);
        const list = byWave.get(n.wave);
        list.push(n);
        maxInWave = Math.max(maxInWave, list.length);
      }
      const laneH = Math.max(106, lanePadY * 2 + maxInWave * pillH + Math.max(0, maxInWave - 1) * pillGap);
      rowLayouts.push({ sw, y: curY, h: laneH, byWave });
      curY += laneH + rowGap;
    }

    const bodyBottom = curY - rowGap;
    const guidesGroup = svgNode('g', { class: 'ws-metro-guides' });
    if (swarms.length > 0) {
      for (let w = 0; w < waveCols; w += 1) {
        const cx = matrixLeft + w * (colW + colGap) + colW / 2;
        guidesGroup.appendChild(svgNode('line', {
          x1: cx,
          y1: margin + headerH,
          x2: cx,
          y2: Math.max(margin + headerH + 40, bodyBottom),
          class: 'ws-metro-guide-line',
          'stroke-dasharray': '4 6',
        }));
      }
    }

    const anchors = new Map();
    const lanesLayer = svgNode('g', { class: 'ws-metro-lanes' });

    rowLayouts.forEach((row, idx) => {
      const sw = row.sw;
      const isFocused = focus.focusId === sw.swarm_id;
      const isDimmed = focus.hasFocus && !focus.activeSwarms.has(sw.swarm_id);

      anchors.set(sw.swarm_id, {
        x: margin,
        y: row.y,
        w: laneTotalW,
        h: row.h,
        cx: margin + laneTotalW / 2,
        cy: row.y + row.h / 2,
        left: { x: margin, y: row.y + row.h / 2 },
        right: { x: margin + laneTotalW, y: row.y + row.h / 2 },
        top: { x: margin + laneTotalW / 2, y: row.y },
        bottom: { x: margin + laneTotalW / 2, y: row.y + row.h },
      });

      const lane = svgNode('g', {
        class: `ws-metro-lane${isFocused ? ' is-focused' : ''}${isDimmed ? ' is-dimmed' : ''}`,
      });

      lane.appendChild(svgNode('rect', {
        x: margin,
        y: row.y,
        width: laneTotalW,
        height: row.h,
        rx: 14,
        class: 'ws-metro-lane-bg',
        stroke: isFocused ? sw.element.colors[0] : 'rgba(148, 163, 184, 0.22)',
        'stroke-width': isFocused ? 2 : 1.1,
      }));

      lane.appendChild(svgNode('line', {
        x1: matrixLeft,
        y1: row.y + row.h / 2,
        x2: margin + laneTotalW - 16,
        y2: row.y + row.h / 2,
        stroke: sw.element.colors[0],
        'stroke-opacity': 0.25,
        'stroke-width': 2.2,
      }));

      const rail = svgNode('g', {
        class: `ws-portal-card ws-metro-rail${isFocused ? ' is-focused' : ''}`,
        'data-ws-portal-swarm': sw.swarm_id,
      });
      rail.appendChild(svgNode('rect', {
        x: margin + 2,
        y: row.y + 2,
        width: railW,
        height: row.h - 4,
        rx: 12,
        class: 'ws-metro-rail-bg',
      }));
      rail.appendChild(svgNode('rect', {
        x: margin + 4,
        y: row.y + 10,
        width: 4,
        height: row.h - 20,
        rx: 2,
        fill: sw.element.colors[0],
      }));
      rail.appendChild(buildOrbGroup(margin + 30, row.y + 34, 15, sw.element));
      rail.appendChild(svgNode('text', {
        x: margin + 54,
        y: row.y + 30,
        class: 'ws-portal-title',
        'font-size': 14,
        'font-weight': 700,
      }, trimText(sw.title, 22)));
      rail.appendChild(svgNode('text', {
        x: margin + 54,
        y: row.y + 49,
        class: 'ws-portal-meta',
        'font-size': 12,
      }, trimText(`${formatPct(sw.effective_pct)} · ${sw.done_tasks}/${sw.total_tasks} · ${formatTok(sw.total_tokens)}`, 27)));
      rail.appendChild(buildDiveButton(margin + railW - 86, row.y + row.h - 38, sw.swarm_id));
      rail.appendChild(buildProgressCrown(margin + 14, row.y + row.h - 14, railW - 110, 5, sw, `${uid}-mcrown-${idx}`));
      lane.appendChild(rail);

      for (let w = 0; w < waveCols; w += 1) {
        const list = row.byWave.get(w) || [];
        if (!list.length) continue;
        const px = matrixLeft + w * (colW + colGap) + 6;
        const totalStackH = list.length * pillH + Math.max(0, list.length - 1) * pillGap;
        const startPillY = row.y + Math.max(lanePadY, (row.h - totalStackH) / 2);
        list.forEach((node, nIdx) => {
          const py = startPillY + nIdx * (pillH + pillGap);
          const st = resolveStatusStyle(node.status);
          const pill = svgNode('g', { class: 'ws-metro-pill', 'data-ws-task': node.name });
          pill.appendChild(svgNode('rect', {
            x: px,
            y: py,
            width: colW - 12,
            height: pillH,
            rx: 9,
            fill: 'rgba(13, 19, 30, 0.78)',
            stroke: st.color,
            'stroke-opacity': 0.55,
            'stroke-width': 1.2,
            class: 'ws-metro-pill-bg',
          }));
          pill.appendChild(svgNode('circle', {
            cx: px + 14,
            cy: py + pillH / 2,
            r: 4.5,
            fill: st.color,
          }));
          pill.appendChild(svgNode('text', {
            x: px + 26,
            y: py + 21,
            class: 'ws-task-title',
            'font-size': 12,
            'font-weight': 600,
          }, trimText(node.label || node.name, 19)));
          lane.appendChild(pill);
        });
      }
      lanesLayer.appendChild(lane);
    });

    const dockY = (swarms.length ? bodyBottom : (margin + headerH)) + 28;
    const dock = buildPeerDock(model, margin, dockY, Math.max(540, laneTotalW), anchors, uid);

    const linksLayer = svgNode('g', { class: 'ws-links-layer' });
    let rightBowMax = 0;
    let jumpIdx = 0;
    model.links.forEach((lnk, idx) => {
      const src = anchors.get(lnk.from);
      const dst = anchors.get(lnk.to);
      if (!src || !dst || lnk.from === lnk.to) return;
      linksLayer.appendChild(buildCrossLinkArc(lnk, idx, src, dst, focus, 'metro', jumpIdx, markerIds));
      rightBowMax = Math.max(rightBowMax, 130 + (jumpIdx % 5) * 28);
      jumpIdx += 1;
    });

    world.appendChild(guidesGroup);
    world.appendChild(headerGroup);
    world.appendChild(lanesLayer);
    world.appendChild(linksLayer);
    world.appendChild(dock.group);

    const contentW = Math.max(margin * 2 + laneTotalW + rightBowMax, margin * 2 + dock.width + rightBowMax);
    const contentH = dockY + dock.height + margin;
    return { width: contentW, height: Math.max(contentH, 240) };
  }

  function applyWorldTransform(mount) {
    if (!mount || !mount.worldEl) return;
    const { tx, ty, scale } = mount.view;
    const clampedScale = clamp(scale, 0.25, 2.8);
    mount.worldEl.setAttribute('transform', `translate(${safeNum(tx, 0).toFixed(2)}, ${safeNum(ty, 0).toFixed(2)}) scale(${clampedScale.toFixed(4)})`);
    if (mount.zoomLabelEl) {
      mount.zoomLabelEl.textContent = `${Math.round(clampedScale * 100)}%`;
    }
    if (N.livingGrid?.syncViewport) {
      try {
        N.livingGrid.syncViewport(clampedScale);
      } catch (_) {}
    }
  }

  function fitViewToContainer(mount) {
    if (!mount) return;
    let rect = { width: 960, height: 560 };
    if (typeof mount.el?.getBoundingClientRect === 'function') {
      const r = mount.el.getBoundingClientRect();
      if (r && r.width > 40 && r.height > 40) rect = r;
    }
    const cw = Math.max(320, safeNum(mount.view.contentW, 760));
    const ch = Math.max(200, safeNum(mount.view.contentH, 420));
    const availW = Math.max(240, rect.width - 36);
    const availH = Math.max(180, rect.height - 84);
    const fitScale = clamp(Math.min(availW / cw, availH / ch), 0.35, 1.15);
    mount.view.scale = fitScale;
    mount.view.tx = (rect.width - cw * fitScale) / 2;
    mount.view.ty = Math.max(14, (rect.height - 54 - ch * fitScale) / 2);
    mount.userAdjusted = false;
    applyWorldTransform(mount);
  }

  function zoomAroundPoint(mount, factor, cx, cy) {
    if (!mount) return;
    const prev = clamp(mount.view.scale, 0.25, 2.8);
    const next = clamp(prev * factor, 0.3, 2.5);
    if (Math.abs(next - prev) < 0.0001) return;
    const wx = (cx - mount.view.tx) / prev;
    const wy = (cy - mount.view.ty) / prev;
    mount.view.scale = next;
    mount.view.tx = cx - wx * next;
    mount.view.ty = cy - wy * next;
    mount.userAdjusted = true;
    applyWorldTransform(mount);
  }

  function resolveDiveHandler(mount, swarmId) {
    if (!swarmId) return;
    const opts = mount.opts || {};
    if (typeof opts.onDiveSwarm === 'function') {
      opts.onDiveSwarm(swarmId);
      return;
    }
    if (typeof opts.onOpenSwarm === 'function') {
      opts.onOpenSwarm(swarmId);
      return;
    }
    if (N.store && N.actions) {
      N.store.dispatch(N.actions.swarmSelected(swarmId));
      if (typeof N.actions.graphScopeSet === 'function') {
        N.store.dispatch(N.actions.graphScopeSet('swarm'));
      }
    }
  }

  function resolveFocusHandler(mount, nextFocus) {
    const clean = String(nextFocus || '');
    mount.focusId = clean;
    if (N.store && N.actions?.wsGraphFocusSet) {
      N.store.dispatch(N.actions.wsGraphFocusSet(clean));
    }
    const opts = mount.opts || {};
    if (typeof opts.onFocusChange === 'function') opts.onFocusChange(clean);
    else if (typeof opts.onSelectSwarm === 'function') opts.onSelectSwarm(clean);
    render(mount.el, mount.rawData, { ...opts, focusId: clean, preserveView: true });
  }

  function bindViewportInteractions(mount) {
    if (!mount || mount.listenersBound || typeof mount.el?.addEventListener !== 'function') return;
    mount.listenersBound = true;
    const el = mount.el;

    const onPointerDown = (ev) => {
      if (ev.button !== undefined && ev.button !== 0) return;
      const target = ev.target;
      if (target?.closest?.('[data-ws-dive-swarm], [data-ws-hud-action], button')) return;
      mount.view.dragging = true;
      mount.view.moved = false;
      mount.view.startX = safeNum(ev.clientX, 0);
      mount.view.startY = safeNum(ev.clientY, 0);
      mount.view.startTx = mount.view.tx;
      mount.view.startTy = mount.view.ty;
      el.classList?.add('is-panning');
    };

    const onPointerMove = (ev) => {
      if (!mount.view.dragging) return;
      const dx = safeNum(ev.clientX, 0) - mount.view.startX;
      const dy = safeNum(ev.clientY, 0) - mount.view.startY;
      if (Math.abs(dx) > 4 || Math.abs(dy) > 4) mount.view.moved = true;
      mount.view.tx = mount.view.startTx + dx;
      mount.view.ty = mount.view.startTy + dy;
      mount.userAdjusted = true;
      applyWorldTransform(mount);
    };

    const endDrag = () => {
      if (!mount.view.dragging) return;
      mount.view.dragging = false;
      el.classList?.remove('is-panning');
    };

    const onWheel = (ev) => {
      if (typeof ev.preventDefault === 'function') ev.preventDefault();
      let cx = 420;
      let cy = 240;
      if (typeof el.getBoundingClientRect === 'function') {
        const rect = el.getBoundingClientRect();
        cx = safeNum(ev.clientX, rect.width / 2) - rect.left;
        cy = safeNum(ev.clientY, rect.height / 2) - rect.top;
      }
      const factor = ev.deltaY < 0 ? 1.12 : 0.89;
      zoomAroundPoint(mount, factor, cx, cy);
    };

    const onClick = (ev) => {
      const target = ev.target;
      const hudBtn = target?.closest?.('[data-ws-hud-action]');
      if (hudBtn) {
        const action = hudBtn.getAttribute('data-ws-hud-action');
        if (action === 'fit') fitViewToContainer(mount);
        else if (action === 'one') {
          mount.view.scale = 1;
          mount.view.tx = 20;
          mount.view.ty = 20;
          mount.userAdjusted = true;
          applyWorldTransform(mount);
        } else if (action === 'zoom-in' || action === 'zoom-out') {
          const rect = typeof el.getBoundingClientRect === 'function' ? el.getBoundingClientRect() : { width: 800, height: 500 };
          zoomAroundPoint(mount, action === 'zoom-in' ? 1.18 : 0.84, rect.width / 2, rect.height / 2);
        } else if (action === 'clear-focus') {
          resolveFocusHandler(mount, '');
        }
        return;
      }

      if (mount.view.moved) {
        mount.view.moved = false;
        return;
      }

      const diveEl = target?.closest?.('[data-ws-dive-swarm]');
      if (diveEl) {
        if (typeof ev.stopPropagation === 'function') ev.stopPropagation();
        resolveDiveHandler(mount, diveEl.getAttribute('data-ws-dive-swarm'));
        return;
      }

      const soloEl = target?.closest?.('[data-ws-solo-id]');
      if (soloEl) {
        const sid = soloEl.getAttribute('data-ws-solo-id');
        const solo = (mount.model?.solos || []).find((s) =>
          (s.session_id || s.conv_id) === sid || s.session_id === sid || s.conv_id === sid
        );
        if (solo && typeof mount.opts?.onSelectSolo === 'function') mount.opts.onSelectSolo(solo);
        return;
      }

      const remoteEl = target?.closest?.('[data-ws-remote-id]');
      if (remoteEl) {
        const rid = remoteEl.getAttribute('data-ws-remote-id');
        const rem = (mount.model?.remotes || []).find((r) =>
          (r.full_session_id || r.session_id) === rid || r.full_session_id === rid || r.session_id === rid
        );
        if (rem && typeof mount.opts?.onSelectRemote === 'function') mount.opts.onSelectRemote(rem);
        return;
      }

      const portalEl = target?.closest?.('[data-ws-portal-swarm]');
      if (portalEl) {
        const sid = portalEl.getAttribute('data-ws-portal-swarm');
        resolveFocusHandler(mount, mount.focusId === sid ? '' : sid);
        return;
      }

      if (mount.focusId && target?.closest?.('.ws-graph-svg') && !target?.closest?.('.ws-portal-card')) {
        resolveFocusHandler(mount, '');
      }
    };

    const onDblClick = (ev) => {
      const portalEl = ev.target?.closest?.('[data-ws-portal-swarm]');
      if (!portalEl) return;
      if (typeof ev.stopPropagation === 'function') ev.stopPropagation();
      resolveDiveHandler(mount, portalEl.getAttribute('data-ws-portal-swarm'));
    };

    const onKeyDown = (ev) => {
      if (ev.key !== 'Enter' && ev.key !== ' ') return;
      const diveEl = ev.target?.closest?.('[data-ws-dive-swarm]');
      if (!diveEl) return;
      if (typeof ev.preventDefault === 'function') ev.preventDefault();
      resolveDiveHandler(mount, diveEl.getAttribute('data-ws-dive-swarm'));
    };

    el.addEventListener('pointerdown', onPointerDown);
    el.addEventListener('pointermove', onPointerMove);
    el.addEventListener('pointerup', endDrag);
    el.addEventListener('pointercancel', endDrag);
    el.addEventListener('wheel', onWheel, { passive: false });
    el.addEventListener('click', onClick);
    el.addEventListener('dblclick', onDblClick);
    el.addEventListener('keydown', onKeyDown);

    if (typeof root.ResizeObserver === 'function') {
      mount.resizeObserver = new root.ResizeObserver(() => {
        if (!mount.userAdjusted) fitViewToContainer(mount);
      });
      mount.resizeObserver.observe(el);
    }

    mount.cleanupListeners = () => {
      el.removeEventListener('pointerdown', onPointerDown);
      el.removeEventListener('pointermove', onPointerMove);
      el.removeEventListener('pointerup', endDrag);
      el.removeEventListener('pointercancel', endDrag);
      el.removeEventListener('wheel', onWheel);
      el.removeEventListener('click', onClick);
      el.removeEventListener('dblclick', onDblClick);
      el.removeEventListener('keydown', onKeyDown);
      mount.resizeObserver?.disconnect?.();
      mount.resizeObserver = null;
      mount.listenersBound = false;
    };
  }

  function buildHud(mount, model, focus, layout) {
    const hud = htmlNode('div', { class: 'ws-graph-hud', 'data-ws-hud': 'true' });

    const stats = htmlNode('div', { class: 'ws-graph-hud-stats' });
    const branchSuffix = model.branch ? ` @ ${model.branch}` : '';
    stats.appendChild(htmlNode('span', { class: 'ws-hud-chip' }, `${model.repoName}${branchSuffix}`));
    stats.appendChild(htmlNode('span', { class: 'ws-hud-chip' }, `${model.swarms.length} swarms · ${model.links.length} links`));
    if (model.overlaps.length > 0) {
      stats.appendChild(htmlNode('span', { class: 'ws-hud-chip is-warn' }, `${model.overlaps.length} overlap${model.overlaps.length === 1 ? '' : 's'}`));
    }
    if (model.dirtyUnmerged) {
      stats.appendChild(htmlNode('span', { class: 'ws-hud-chip is-warn' }, 'Dirty unmerged'));
    }
    stats.appendChild(htmlNode('span', { class: 'ws-hud-chip' }, layout === 'metro' ? 'Metro' : 'Portals'));

    if (focus.hasFocus) {
      const focusedSwarm = model.swarms.find((s) => s.swarm_id === focus.focusId);
      const clearBtn = htmlNode('button', {
        type: 'button',
        class: 'ws-graph-hud-btn is-focus',
        'data-ws-hud-action': 'clear-focus',
      }, `Focus: ${trimText(focusedSwarm?.title || focus.focusId, 20)} ×`);
      stats.appendChild(clearBtn);
    }

    const controls = htmlNode('div', { class: 'ws-graph-hud-controls' });
    controls.appendChild(htmlNode('button', {
      type: 'button',
      class: 'ws-graph-hud-btn',
      'data-ws-hud-action': 'zoom-out',
      'aria-label': 'Zoom out',
    }, '−'));
    const zoomPill = htmlNode('span', { class: 'ws-graph-hud-zoom' }, `${Math.round(mount.view.scale * 100)}%`);
    mount.zoomLabelEl = zoomPill;
    controls.appendChild(zoomPill);
    controls.appendChild(htmlNode('button', {
      type: 'button',
      class: 'ws-graph-hud-btn',
      'data-ws-hud-action': 'zoom-in',
      'aria-label': 'Zoom in',
    }, '+'));
    controls.appendChild(htmlNode('button', {
      type: 'button',
      class: 'ws-graph-hud-btn',
      'data-ws-hud-action': 'fit',
    }, 'Fit'));
    controls.appendChild(htmlNode('button', {
      type: 'button',
      class: 'ws-graph-hud-btn',
      'data-ws-hud-action': 'one',
    }, '1:1'));

    hud.appendChild(stats);
    hud.appendChild(controls);
    return hud;
  }

  function renderEmptyScene(el, model) {
    const box = htmlNode('div', { class: 'ws-graph-empty', 'data-ws-empty': 'true' });
    box.appendChild(htmlNode('div', { class: 'ws-graph-empty-title' }, 'No workspace graph activity'));
    const sub = model.wsKey
      ? `No active swarms or peers found for ${model.repoName}.`
      : 'Select a workspace to inspect swarms, task waves, and peer activity.';
    box.appendChild(htmlNode('div', { class: 'ws-graph-empty-sub' }, sub));
    el.appendChild(box);
  }

  function resolveContainer(candidate) {
    if (candidate && typeof candidate === 'object' && typeof candidate.appendChild === 'function') {
      return candidate;
    }
    if (typeof root.document?.getElementById === 'function') {
      return root.document.getElementById('workspace-graph-box');
    }
    return lastContainer;
  }

  function parseRenderArgs(arg0, arg1, arg2) {
    if (arg0 && typeof arg0 === 'object' && typeof arg0.appendChild === 'function') {
      return { container: arg0, data: arg1, opts: (arg2 && typeof arg2 === 'object') ? arg2 : {} };
    }
    const opts = (arg1 && typeof arg1 === 'object') ? arg1 : {};
    return {
      container: resolveContainer(opts.container || opts.viewport),
      data: arg0,
      opts,
    };
  }

  function getOrCreateMount(el) {
    let mount = mountMap.get(el);
    if (!mount) {
      mountSeq += 1;
      mount = {
        uid: `ws${mountSeq}`,
        el,
        view: { tx: 20, ty: 20, scale: 1, contentW: 760, contentH: 420, dragging: false, startX: 0, startY: 0, startTx: 0, startTy: 0, moved: false },
        userAdjusted: false,
        listenersBound: false,
        focusId: '',
        layout: 'portals',
      };
      mountMap.set(el, mount);
    }
    lastContainer = el;
    return mount;
  }

  function render(containerOrData, maybeDataOrOpts, maybeOpts) {
    const parsed = parseRenderArgs(containerOrData, maybeDataOrOpts, maybeOpts);
    const el = parsed.container;
    if (!el || typeof el.appendChild !== 'function') return null;

    const mount = getOrCreateMount(el);
    mount.rawData = parsed.data;
    mount.opts = parsed.opts || {};

    const storeState = N.store?.getState?.();
    const layoutRaw = parsed.opts.layout
      || (storeState && N.selectors?.selectWsGraphLayout?.(storeState))
      || N.state?.wsGraphLayout
      || 'portals';
    const layout = String(layoutRaw).toLowerCase() === 'metro' ? 'metro' : 'portals';

    const focusRaw = parsed.opts.focusId !== undefined
      ? parsed.opts.focusId
      : (parsed.opts.selectedSwarmId !== undefined
        ? parsed.opts.selectedSwarmId
        : ((storeState && N.selectors?.selectWsGraphFocus?.(storeState)) || N.state?.wsGraphFocus || ''));

    const model = normalizeWorkspaceGraph(parsed.data);
    const focus = computeFocusState(model, focusRaw);
    mount.model = model;
    mount.focusId = focus.focusId;
    mount.layout = layout;

    el.classList?.add('ws-graph-viewport');
    el.setAttribute?.('data-ws-layout', layout);
    clearChildren(el);

    let rectW = 960;
    if (typeof el.getBoundingClientRect === 'function') {
      const rect = el.getBoundingClientRect();
      if (rect && rect.width > 60) rectW = rect.width;
    }

    const isEmpty = model.swarms.length === 0 && model.solos.length === 0 && model.remotes.length === 0 && model.overlaps.length === 0;
    if (isEmpty) {
      renderEmptyScene(el, model);
      mount.svgEl = null;
      mount.worldEl = null;
      el.appendChild(buildHud(mount, model, focus, layout));
      bindViewportInteractions(mount);
      return mount;
    }

    const svg = svgNode('svg', {
      class: 'ws-graph-svg',
      width: '100%',
      height: '100%',
      'data-ws-layout': layout,
      role: 'img',
      'aria-label': `Workspace graph for ${model.repoName} in ${layout} layout`,
    });
    const markerIds = appendArrowMarkers(svg, mount.uid);
    const world = svgNode('g', { class: 'ws-graph-world' });

    const dims = layout === 'metro'
      ? buildMetroScene(world, model, focus, rectW, mount.uid, markerIds)
      : buildPortalsScene(world, model, focus, rectW, mount.uid, markerIds);

    mount.view.contentW = dims.width;
    mount.view.contentH = dims.height;
    mount.svgEl = svg;
    mount.worldEl = world;

    svg.appendChild(world);
    el.appendChild(svg);
    el.appendChild(buildHud(mount, model, focus, layout));

    bindViewportInteractions(mount);
    if (parsed.opts.preserveView || mount.userAdjusted) {
      applyWorldTransform(mount);
    } else {
      fitViewToContainer(mount);
    }
    return mount;
  }

  function clear(containerEl) {
    const el = resolveContainer(containerEl);
    if (!el) return;
    const mount = mountMap.get(el);
    if (mount) {
      mount.cleanupListeners?.();
      mount.svgEl = null;
      mount.worldEl = null;
      mount.zoomLabelEl = null;
      mount.model = null;
    }
    clearChildren(el);
    el.classList?.remove('is-panning');
  }

  function resetView(containerEl) {
    const el = resolveContainer(containerEl);
    if (!el) return;
    const mount = mountMap.get(el);
    if (mount) fitViewToContainer(mount);
  }

  N.wsGraph = {
    render,
    clear,
    resetView,
  };
})(typeof window !== 'undefined' ? window : globalThis);
