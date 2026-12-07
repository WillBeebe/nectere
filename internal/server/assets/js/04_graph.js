(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const SVG_NS = 'http://www.w3.org/2000/svg';
  const { trim, glyphIdForBucket, sentenceCase } = N.fmt;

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
      if (n.shape !== 'rect') continue;
      const sig = `${depths.get(n.key) || 0}|${n.kind}|${inMap.get(n.key).slice().sort().join(',')}|${outMap.get(n.key).slice().sort().join(',')}`;
      if (!groups.has(sig)) groups.set(sig, []);
      groups.get(sig).push(n);
    }

    const remap = new Map();
    const nextNodes = [];
    const consumed = new Set();
    for (const n of nodes) {
      if (consumed.has(n.key)) continue;
      if (n.shape === 'rect') {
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
    const isSettled = (n) => n && n.shape === 'rect' && n.bucket === 'ok';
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

  function computeLayout(nodes, edges, containerW, orientation) {
    const layers = buildOrderedLayers(nodes, edges);
    const pos = new Map();
    const padX = 16;
    const padY = 16;

    if (!layers.length) {
      return { layers, pos, contentW: containerW, contentH: 140 };
    }

    if (orientation === 'LR') {
      const hasBranchLabels = edges.some((e) => e.isBranchCondition && e.label);
      const gapX = hasBranchLabels ? 82 : 44;
      const gapY = 14;
      const cols = Math.max(1, layers.length);
      const availPerCol = Math.floor((containerW - padX * 2 - gapX * (cols - 1)) / cols);
      const nodeW = Math.min(204, Math.max(168, availPerCol));
      const colHeights = layers.map((layer) =>
        layer.reduce((sum, n, i) => sum + (n.shape === 'cluster' ? 46 : 54) + (i > 0 ? gapY : 0), 0)
      );
      const maxColH = Math.max(...colHeights, 54);
      const totalH = maxColH + padY * 2;
      let curX = padX;
      layers.forEach((layer, cIdx) => {
        let curY = padY + Math.floor((maxColH - colHeights[cIdx]) / 2);
        layer.forEach((n) => {
          const h = n.shape === 'cluster' ? 46 : 54;
          pos.set(n.key, { x: curX, y: curY, w: nodeW, h, layer: cIdx });
          curY += h + gapY;
        });
        curX += nodeW + gapX;
      });
      const usedW = curX - gapX + padX;
      return { layers, pos, contentW: Math.max(164, usedW), contentH: Math.max(164, totalH + 46) };
    }

    // Top-down (TD): maintain legible card widths (>= 168px so 12px text never cramps or auto-shrinks).
    const W = Math.max(280, Math.floor(containerW));
    const gapX = 12;
    const gapY = 34;
    const subRowGap = 10;
    const maxPerRow = W < 368 ? 1 : W < 590 ? 2 : W < 860 ? 3 : Math.max(4, Math.floor((W - padX * 2 + gapX) / (196 + gapX)));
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
        const w = Math.min(capW, Math.max(166, Math.floor(avail / m)));
        const rowW = m * w + (m - 1) * gapX;
        maxRowW = Math.max(maxRowW, rowW + padX * 2);
        const startX = Math.max(padX, Math.floor((W - rowW) / 2));
        let rowMaxH = 0;
        row.forEach((n, idx) => {
          const h = n.shape === 'cluster' ? 46 : 54;
          rowMaxH = Math.max(rowMaxH, h);
          pos.set(n.key, { x: startX + idx * (w + gapX), y: curY, w, h, layer: lIdx });
        });
        curY += rowMaxH + (rIdx < rows.length - 1 ? subRowGap : 0);
      });
      if (lIdx < layers.length - 1) curY += gapY;
    });

    let minX = Infinity;
    let maxX = 0;
    for (const p of pos.values()) {
      if (p.x < minX) minX = p.x;
      if (p.x + p.w > maxX) maxX = p.x + p.w;
    }
    if (Number.isFinite(minX) && minX > padX) {
      const shift = minX - padX;
      for (const p of pos.values()) p.x -= shift;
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
    const y1 = src.y + src.h;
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
    const use = svgEl('use', { width: 12, height: 12 });
    use.setAttribute('href', `#${glyphId}`);
    host.appendChild(use);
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

  function createNodeElement(node, box, markerPrefix) {
    const g = svgEl('g', {
      class: 'g-node',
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
      transform: `translate(${leftPad}, ${node.shape === 'cluster' ? 11 : 13})`,
    });
    g.appendChild(glyphHost);

    const textX = leftPad + 18;
    const titleEl = svgEl('text', {
      class: 'node-title',
      x: textX,
      y: node.shape === 'cluster' ? 21 : 23,
    });
    const subEl = svgEl('text', {
      class: 'node-sub',
      x: textX,
      y: node.shape === 'cluster' ? 37 : 41,
    });
    g.appendChild(titleEl);
    g.appendChild(subEl);

    let hopEl = null;
    if (node.shape === 'rect') {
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
    }

    g._refs = { tip, glyphHost, titleEl, subEl, hopEl, textW: box.w - textX - (node.shape === 'hex' ? 14 : 10), glyphId: '' };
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

  function createGraphController({ svg, viewport, emptyEl, controlsEl, legendEl, prefix, onSelect, onOpenChat }) {
    const markerId = `${prefix}-arrow`;
    const expandedClusters = new Set();
    const nodeEls = new Map();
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
    const nodesLayer = svgEl('g', { class: 'g-nodes' });
    const labelsLayer = svgEl('g', { class: 'g-edge-labels' });
    vpGroup.appendChild(edgesLayer);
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
        const maxTitleChars = Math.max(10, Math.floor(refs.textW / 7.2));
        const maxSubChars = Math.max(12, Math.floor(refs.textW / 6.7));
        const nextTitle = trim(node.title, maxTitleChars);
        const nextSub = trim(node.subtitle, maxSubChars);
        if (refs.titleEl.textContent !== nextTitle) refs.titleEl.textContent = nextTitle;
        if (refs.subEl.textContent !== nextSub) refs.subEl.textContent = nextSub;

        const nextGlyph = glyphIdForBucket(node.bucket, {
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
        el.classList.toggle('is-feeding', feeding);
        el.classList.toggle('is-issue', !feeding && issue);
        el.classList.toggle('is-blocked', !feeding && !issue && blocked);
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
        edgeEls.clear();
        edgesLayer.innerHTML = '';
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
          return `${n.key}:${n.shape}:${b?.x},${b?.y},${b?.w},${b?.h}`;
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
        edgeEls.clear();
        edgesLayer.innerHTML = '';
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
      if (e.target.closest('[data-hop-conv]')) return;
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
      const next = g ? g.getAttribute('data-node-key') : null;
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

  N.graph = { createGraphController };
})(window);
