/* 04_graph_canvas.js — Retained TypedArray Canvas2D Scene Renderer for DAG & Workspace Graphs */
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const G = (N._graphInternals = N._graphInternals || {});

  const EMPTY_F32 = new Float32Array(0);
  const EMPTY_U8 = new Uint8Array(0);
  const EMPTY_I32 = new Int32Array(0);
  const EMPTY_U32 = new Uint32Array(0);
  const MAX_GRID_CELLS = 16384;
  const BASE_CELL_SIZE = 256;
  const NODE_CELL_OVERFLOW = 16;

  const STATUS_CODE = Object.freeze({
    pending: 0,
    ok: 1,
    accepted: 1,
    completed: 1,
    done: 1,
    running: 2,
    active: 2,
    waiting: 3,
    blocked: 4,
    failed: 5,
    rejected: 5,
    error: 5,
    superseded: 6,
    skipped: 7,
    cancelled: 7,
    bypassed: 7,
    sealed: 8,
    review: 9,
    reported: 9,
    reviewed: 9,
    needs_input: 10,
    input: 10,
    waiting_input: 10,
    recovering: 11,
    recover: 11,
    waiting_hold: 12,
    hold: 12,
  });

  const STATUS_COLOR = [
    '#64748b', // 0 pending
    '#42ffc0', // 1 ok
    '#c097ff', // 2 running
    '#a3afc7', // 3 waiting
    '#ff9c42', // 4 blocked
    '#ff536d', // 5 failed
    '#397c78', // 6 superseded
    '#64748b', // 7 ghost
    '#df95ff', // 8 sealed
    '#ffcf4b', // 9 review
    '#ff9551', // 10 needs_input
    '#31f6e1', // 11 recovering
    '#aab8d6', // 12 waiting_hold
  ];

  // Legible status text inks matching Aurora foreground tokens (00_tokens/aurora/08_graph.fari)
  // so low-contrast lifecycle stripe hues (#64748b, #397c78, #ff536d) do not double as text ink.
  const STATUS_TEXT_COLOR = [
    '#a0a4bd', // 0 pending (--ink-muted)
    '#42ffc0', // 1 ok (--ok-fg)
    '#ceb0fe', // 2 running (72% active + ink-fg)
    '#a3afc7', // 3 waiting (--waiting-fg)
    '#ff9c42', // 4 blocked (--warn-fg)
    '#ff97a5', // 5 failed (--err-fg)
    '#70d8c4', // 6 superseded (--superseded-fg)
    '#9599b2', // 7 ghost (90% ink-muted + line)
    '#df95ff', // 8 sealed (--sealed-fg)
    '#ffcf4b', // 9 review (--review-fg)
    '#ff9551', // 10 needs_input (--input-fg)
    '#31f6e1', // 11 recovering (--recover-fg)
    '#aab8d6', // 12 waiting_hold (--hold-fg)
  ];
  const GHOST_CARD_BG = '#161826';
  const GHOST_CARD_BORDER = '#555870';
  const GHOST_TITLE_FG = '#d1d2e6';
  const SUPERSEDED_CARD_BG = '#151e27';
  const SUPERSEDED_CARD_BORDER = '#365c65';
  const SUPERSEDED_TITLE_FG = '#dbedf2';

  const EDGE_COLOR_DARK = [
    'rgba(199,201,220,0.48)', // 0 normal
    '#c097ff',                // 1 feeding / bus
    '#ff536d',                // 2 issue
    '#ff9c42',                // 3 blocked / overlap
    '#31f6e1',                // 4 lineage / recovery
    'rgba(160,164,189,0.28)', // 5 bypassed / ghost
  ];

  function zeroCanvas(cv) {
    if (!cv) return;
    try {
      if (cv.width !== 0) cv.width = 0;
      if (cv.height !== 0) cv.height = 0;
    } catch (_) {}
  }

  function hasRequired2D(ctx) {
    return Boolean(
      ctx
      && typeof ctx.setTransform === 'function'
      && typeof ctx.clearRect === 'function'
      && typeof ctx.fillRect === 'function'
      && typeof ctx.beginPath === 'function'
      && typeof ctx.moveTo === 'function'
      && typeof ctx.lineTo === 'function'
      && typeof ctx.bezierCurveTo === 'function'
      && typeof ctx.closePath === 'function'
      && typeof ctx.save === 'function'
      && typeof ctx.restore === 'function'
      && typeof ctx.stroke === 'function'
      && typeof ctx.fill === 'function'
      && typeof ctx.fillText === 'function'
    );
  }

  function drawRoundRect(ctx, x, y, w, h, r) {
    const rr = Math.min(r, w * 0.5, h * 0.5);
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') {
      ctx.roundRect(x, y, w, h, rr);
      return;
    }
    ctx.moveTo(x + rr, y);
    ctx.lineTo(x + w - rr, y);
    if (typeof ctx.arcTo === 'function') {
      ctx.arcTo(x + w, y, x + w, y + rr, rr);
      ctx.lineTo(x + w, y + h - rr);
      ctx.arcTo(x + w, y + h, x + w - rr, y + h, rr);
      ctx.lineTo(x + rr, y + h);
      ctx.arcTo(x, y + h, x, y + h - rr, rr);
      ctx.lineTo(x, y + rr);
      ctx.arcTo(x, y, x + rr, y, rr);
    } else {
      ctx.lineTo(x + w, y + h);
      ctx.lineTo(x, y + h);
    }
    ctx.closePath();
  }

  function drawHex(ctx, x, y, w, h) {
    const c = Math.min(11, w * 0.25);
    const ym = y + h * 0.5;
    ctx.beginPath();
    ctx.moveTo(x + c, y);
    ctx.lineTo(x + w - c, y);
    ctx.lineTo(x + w, ym);
    ctx.lineTo(x + w - c, y + h);
    ctx.lineTo(x + c, y + h);
    ctx.lineTo(x, ym);
    ctx.closePath();
  }

  function clipLabel(text, maxPx, charPx) {
    if (!text) return '';
    const maxCh = Math.floor(maxPx / charPx);
    if (maxCh < 2) return '';
    if (text.length <= maxCh) return text;
    return maxCh <= 3 ? text.slice(0, maxCh) : (text.slice(0, maxCh - 1) + '…');
  }

  function makeNoopScene() {
    return {
      isSupported: false,
      canvas: null,
      setScene() {},
      render() {},
      hitTest: () => null,
      resize() {},
      release() {},
      clear() {},
      destroy() {},
      getStats: () => ({
        active: false, isSupported: false, nodeCount: 0, edgeCount: 0,
        backingW: 0, backingH: 0, draws: 0,
      }),
    };
  }

  function createCanvasGraphScene(opts) {
    const cfg = opts || {};
    const container = cfg.container || cfg.viewport || null;
    if (typeof document === 'undefined' || typeof document.createElement !== 'function' || !container) {
      return makeNoopScene();
    }
    const canvas = document.createElement('canvas');
    let ctx = null;
    try {
      ctx = typeof canvas.getContext === 'function' ? canvas.getContext('2d') : null;
    } catch (_) {
      ctx = null;
    }
    if (!hasRequired2D(ctx)) {
      zeroCanvas(canvas);
      return makeNoopScene();
    }

    const MAX_CANVAS_PIXELS = 1400000;
    const maxDpr = Math.max(1, Math.min(2, Number(cfg.maxDpr) || 1.5));
    const pixelCap = Math.max(10000, Math.min(MAX_CANVAS_PIXELS, Number(cfg.maxPixels) || MAX_CANVAS_PIXELS));
    canvas.className = cfg.className || 'dag-canvas-layer';
    canvas.setAttribute?.('aria-hidden', 'true');
    if (canvas.style) {
      canvas.style.position = 'absolute';
      canvas.style.top = '0';
      canvas.style.left = '0';
      canvas.style.pointerEvents = 'none';
      canvas.style.display = 'none';
      canvas.style.zIndex = '1';
    }
    if (cfg.viewport && container === cfg.viewport.parentElement && typeof container.insertBefore === 'function') {
      container.insertBefore(canvas, cfg.viewport);
    } else if (typeof container.insertBefore === 'function') {
      container.insertBefore(canvas, container.firstChild || null);
    } else if (typeof container.appendChild === 'function') {
      container.appendChild(canvas);
    }

    let destroyed = false;
    let active = false;
    let sceneKind = 'dag';
    let livingGridOn = false;
    let palette = null;
    let selectedKey = '';
    let hoveredKey = '';
    let nodeCount = 0;
    let edgeCount = 0;
    let draws = 0;
    let cssW = 0;
    let cssH = 0;
    let dpr = 1;
    let dprX = 1;
    let dprY = 1;
    let drawRaf = 0;
    let pendingVp = null;
    let keyToIndex = new Map();

    let nodeRects = EMPTY_F32;
    let nodeFlags = EMPTY_U8;
    let nodeProg = EMPTY_U8;
    let nodeMetaFlags = EMPTY_U8;
    let nodeKeys = [];
    let nodeTitles = [];
    let nodeSubs = [];
    let nodeRow3 = [];
    let nodeElapsed = [];
    let nodeHost = [];
    let nodeGen = [];
    let nodeWit = [];
    let nodeColors = [];
    let edgeCoords = EMPTY_F32;
    let edgeBounds = EMPTY_F32;
    let edgeFlags = EMPTY_U8;
    let edgeKeys = [];

    let gridMinX = 0;
    let gridMinY = 0;
    let gridCols = 0;
    let gridRows = 0;
    let gridInv = 1 / BASE_CELL_SIZE;
    let gridOffsets = EMPTY_I32;
    let gridItems = EMPTY_I32;
    let overflowNodes = [];
    let seenStamp = EMPTY_U32;
    let stampSeq = 0;
    let visIndices = [];

    function resetBuffers() {
      nodeRects = EMPTY_F32;
      nodeFlags = EMPTY_U8;
      nodeProg = EMPTY_U8;
      nodeMetaFlags = EMPTY_U8;
      nodeKeys = [];
      nodeTitles = [];
      nodeSubs = [];
      nodeRow3 = [];
      nodeElapsed = [];
      nodeHost = [];
      nodeGen = [];
      nodeWit = [];
      nodeColors = [];
      edgeCoords = EMPTY_F32;
      edgeBounds = EMPTY_F32;
      edgeFlags = EMPTY_U8;
      edgeKeys = [];
      gridOffsets = EMPTY_I32;
      gridItems = EMPTY_I32;
      overflowNodes = [];
      seenStamp = EMPTY_U32;
      visIndices = [];
      keyToIndex = new Map();
      nodeCount = 0;
      edgeCount = 0;
      gridCols = 0;
      gridRows = 0;
      active = false;
    }

    function buildGrid(minX, minY, maxX, maxY) {
      overflowNodes = [];
      if (nodeCount === 0) {
        gridOffsets = EMPTY_I32;
        gridItems = EMPTY_I32;
        gridCols = 0;
        gridRows = 0;
        return;
      }
      const spanW = Math.max(BASE_CELL_SIZE, maxX - minX);
      const spanH = Math.max(BASE_CELL_SIZE, maxY - minY);
      let cell = BASE_CELL_SIZE;
      const est = Math.ceil(spanW / cell) * Math.ceil(spanH / cell);
      if (est > MAX_GRID_CELLS) {
        cell = Math.max(BASE_CELL_SIZE, Math.ceil(Math.sqrt((spanW * spanH) / (MAX_GRID_CELLS * 0.9))));
      }
      gridMinX = minX;
      gridMinY = minY;
      gridInv = 1 / cell;
      gridCols = Math.max(1, Math.ceil(spanW * gridInv));
      gridRows = Math.max(1, Math.ceil(spanH * gridInv));
      const totalCells = gridCols * gridRows;
      const counts = new Int32Array(totalCells);
      let totalRefs = 0;

      for (let i = 0; i < nodeCount; i += 1) {
        const o = i * 4;
        const x0 = nodeRects[o];
        const y0 = nodeRects[o + 1];
        const x1 = x0 + nodeRects[o + 2];
        const y1 = y0 + nodeRects[o + 3];
        const cx0 = Math.max(0, Math.min(gridCols - 1, Math.floor((x0 - gridMinX) * gridInv)));
        const cy0 = Math.max(0, Math.min(gridRows - 1, Math.floor((y0 - gridMinY) * gridInv)));
        const cx1 = Math.max(0, Math.min(gridCols - 1, Math.floor((x1 - gridMinX) * gridInv)));
        const cy1 = Math.max(0, Math.min(gridRows - 1, Math.floor((y1 - gridMinY) * gridInv)));
        const area = (cx1 - cx0 + 1) * (cy1 - cy0 + 1);
        if (area > NODE_CELL_OVERFLOW) {
          overflowNodes.push(i);
          continue;
        }
        for (let cy = cy0; cy <= cy1; cy += 1) {
          const rowOff = cy * gridCols;
          for (let cx = cx0; cx <= cx1; cx += 1) {
            counts[rowOff + cx] += 1;
            totalRefs += 1;
          }
        }
      }

      gridOffsets = new Int32Array(totalCells + 1);
      for (let c = 0; c < totalCells; c += 1) {
        gridOffsets[c + 1] = gridOffsets[c] + counts[c];
        counts[c] = gridOffsets[c];
      }
      gridItems = new Int32Array(totalRefs);
      for (let i = 0; i < nodeCount; i += 1) {
        const o = i * 4;
        const x0 = nodeRects[o];
        const y0 = nodeRects[o + 1];
        const x1 = x0 + nodeRects[o + 2];
        const y1 = y0 + nodeRects[o + 3];
        const cx0 = Math.max(0, Math.min(gridCols - 1, Math.floor((x0 - gridMinX) * gridInv)));
        const cy0 = Math.max(0, Math.min(gridRows - 1, Math.floor((y0 - gridMinY) * gridInv)));
        const cx1 = Math.max(0, Math.min(gridCols - 1, Math.floor((x1 - gridMinX) * gridInv)));
        const cy1 = Math.max(0, Math.min(gridRows - 1, Math.floor((y1 - gridMinY) * gridInv)));
        if ((cx1 - cx0 + 1) * (cy1 - cy0 + 1) > NODE_CELL_OVERFLOW) continue;
        for (let cy = cy0; cy <= cy1; cy += 1) {
          const rowOff = cy * gridCols;
          for (let cx = cx0; cx <= cx1; cx += 1) {
            const idx = rowOff + cx;
            gridItems[counts[idx]] = i;
            counts[idx] += 1;
          }
        }
      }
    }

    function packNodeVisual(nd, outIdx, bucketByKey) {
      const bucket = String(nd.bucket || nd.status || 'pending').trim().toLowerCase();
      const rawStatus = String(nd.status || '').trim().toLowerCase();
      const sc = nd.isRecovering ? 11
        : nd.needsInput ? 10
        : (bucket === 'waiting' && (rawStatus === 'reported' || rawStatus === 'reviewed')) ? 9
        : (STATUS_CODE[bucket] ?? 0);
      const kindCode = nd.shape === 'cluster' ? 1 : nd.shape === 'hex' ? 2 : (sceneKind === 'workspace' ? 3 : 0);
      const denseBit = nd.dense ? 64 : 0;
      const ghostBit = (sc === 6 || sc === 7) ? 128 : 0;
      // Bit layout (Uint8): 0..3 status code (0..15), 4..5 kind (0..3), 6 dense, 7 ghost.
      nodeFlags[outIdx] = (sc & 15) | ((kindCode & 3) << 4) | denseBit | ghostBit;
      nodeProg[outIdx] = Math.max(0, Math.min(100, Math.round(Number(nd.progress) || 0)));
      const isTask = Boolean(nd.kind === 'task' && kindCode === 0);
      const isDenseTask = Boolean(nd.dense && isTask);
      const isHold = sc === 12;
      const isGhost = Boolean(ghostBit);
      const why = (isDenseTask && !isGhost && nd.whyText) ? String(nd.whyText).trim() : '';
      const meterIndet = !isGhost && !isHold && (sc === 2 || sc === 11);
      const meterFull = !isGhost && !isHold && !meterIndet && (sc === 1 || sc === 9 || sc === 5 || sc === 4 || sc === 10);
      const pips = Array.isArray(nd.witnessPips) ? nd.witnessPips : [];
      let wOk = 0;
      let wDis = 0;
      for (let pi = 0; pi < pips.length; pi += 1) {
        if (pips[pi]?.state === 'approve') wOk += 1;
        else if (pips[pi]?.state === 'dissent') wDis += 1;
      }
      const inRev = Boolean(pips.length > 0 && wDis === 0 && sc !== 1 && sc !== 0 && (wOk > 0 || sc === 9 || sc === 3));
      const hasDis = wDis > 0;
      const isFail = !hasDis && sc === 5;
      // Bit layout (Uint8): 0 denseTask, 1 why, 2 meterFull, 3 meterIndet, 4 dissent, 5 failed, 6 task.
      nodeMetaFlags[outIdx] = (isDenseTask ? 1 : 0) | (why ? 2 : 0) | (meterFull ? 4 : 0) | (meterIndet ? 8 : 0) | (hasDis ? 16 : 0) | (isFail ? 32 : 0) | (isTask ? 64 : 0);
      nodeKeys[outIdx] = String(nd.key);
      nodeTitles[outIdx] = String(nd.title || nd.label || nd.id || nd.key);
      nodeSubs[outIdx] = String(isDenseTask ? (nd.activityText || nd.subtitle || '') : (nd.subtitle || nd.meta || ''));
      nodeRow3[outIdx] = isDenseTask ? (why ? `↳ ${why}` : String(nd.assigneeLabel || '')) : '';
      nodeElapsed[outIdx] = isDenseTask ? String(nd.durationLabel || '') : '';
      nodeHost[outIdx] = (isDenseTask && !why) ? String(nd.hostTag || '') : '';
      nodeGen[outIdx] = (isDenseTask && nd.isRetry && nd.genLabel) ? String(nd.genLabel) : '';
      nodeWit[outIdx] = isDenseTask
        ? (hasDis ? 'Dissent' : isFail ? 'Failed' : (pips.length > 0 && (sc === 1 || inRev) ? `${wOk}/${pips.length}` : ''))
        : '';
      nodeColors[outIdx] = nd.color || '';
      bucketByKey.set(nd.key, sc);
    }

    function computeEdgeFlag(e, bucketByKey) {
      let ec = 0;
      let dashed = 0;
      if (sceneKind === 'workspace') {
        if (e.kind === 'overlap') { ec = 3; dashed = 16; }
        else if (e.kind === 'lineage') { ec = 4; }
        else { ec = 1; dashed = 16; }
      } else {
        const sb = bucketByKey.get(e.from) ?? 0;
        const db = bucketByKey.get(e.to) ?? 0;
        if (db === 2 && (sb === 1 || sb === 2 || sb === 3)) ec = 1;
        else if (db === 5) ec = 2;
        else if (db === 4) ec = 3;
        else if (e.kind === 'superseded' || e.isRecovery) { ec = 4; dashed = 16; }
        else if (db === 6 || db === 7 || sb === 6 || sb === 7) { ec = 5; dashed = 16; }
        if (e.kind === 'dispatch' || e.kind === 'origin') dashed = 16;
      }
      return (ec & 7) | dashed | 32;
    }

    function setScene(scene) {
      if (destroyed) return;
      if (!scene || !Array.isArray(scene.nodes) || !scene.nodes.length || !scene.pos) {
        clear();
        return;
      }
      sceneKind = scene.kind === 'workspace' ? 'workspace' : 'dag';
      livingGridOn = Boolean(scene.livingGridOn);
      palette = scene.palette || null;
      selectedKey = String(scene.selectedKey || '');
      hoveredKey = String(scene.hoveredKey || '');
      const orient = scene.orientation === 'LR' ? 'LR' : 'TD';
      const nodes = scene.nodes;
      const edges = Array.isArray(scene.edges) ? scene.edges : [];
      const pos = scene.pos;
      const n = nodes.length;
      const m = edges.length;

      if (nodeRects.length < n * 4 || nodeRects.length > Math.max(1024, n * 8)) {
        nodeRects = new Float32Array(n * 4);
      }
      if (nodeFlags.length < n || nodeFlags.length > Math.max(256, n * 2)) {
        nodeFlags = new Uint8Array(n);
        nodeProg = new Uint8Array(n);
        nodeMetaFlags = new Uint8Array(n);
      }
      if (seenStamp.length < n || seenStamp.length > Math.max(256, n * 2)) {
        seenStamp = new Uint32Array(n);
        stampSeq = 0;
      }
      nodeKeys = new Array(n);
      nodeTitles = new Array(n);
      nodeSubs = new Array(n);
      nodeRow3 = new Array(n);
      nodeElapsed = new Array(n);
      nodeHost = new Array(n);
      nodeGen = new Array(n);
      nodeWit = new Array(n);
      nodeColors = new Array(n);

      const bucketByKey = new Map();
      keyToIndex = new Map();
      let minX = Infinity;
      let minY = Infinity;
      let maxX = -Infinity;
      let maxY = -Infinity;
      let packed = 0;

      for (let i = 0; i < n; i += 1) {
        const nd = nodes[i];
        const b = nd && pos.get(nd.key);
        if (!b) continue;
        const x = Number(b.x) || 0;
        const y = Number(b.y) || 0;
        const w = Math.max(8, Number(b.w) || 0);
        const h = Math.max(8, Number(b.h) || 0);
        const o = packed * 4;
        nodeRects[o] = x;
        nodeRects[o + 1] = y;
        nodeRects[o + 2] = w;
        nodeRects[o + 3] = h;
        if (x < minX) minX = x;
        if (y < minY) minY = y;
        if (x + w > maxX) maxX = x + w;
        if (y + h > maxY) maxY = y + h;

        packNodeVisual(nd, packed, bucketByKey);
        keyToIndex.set(nodeKeys[packed], packed);
        packed += 1;
      }
      nodeCount = packed;
      nodeKeys.length = packed;
      nodeTitles.length = packed;
      nodeSubs.length = packed;
      nodeRow3.length = packed;
      nodeElapsed.length = packed;
      nodeHost.length = packed;
      nodeGen.length = packed;
      nodeWit.length = packed;
      nodeColors.length = packed;

      if (edgeCoords.length < m * 8 || edgeCoords.length > Math.max(2048, m * 16)) {
        edgeCoords = new Float32Array(m * 8);
      }
      if (edgeBounds.length < m * 4 || edgeBounds.length > Math.max(1024, m * 8)) {
        edgeBounds = new Float32Array(m * 4);
      }
      if (edgeFlags.length < m || edgeFlags.length > Math.max(256, m * 2)) {
        edgeFlags = new Uint8Array(m);
      }
      let ePacked = 0;
      for (let i = 0; i < m; i += 1) {
        const e = edges[i];
        if (!e) continue;
        let x1, y1, cx1, cy1, cx2, cy2, x2, y2;
        if (typeof e.x1 === 'number' && typeof e.x2 === 'number') {
          x1 = e.x1; y1 = e.y1; x2 = e.x2; y2 = e.y2;
          cx1 = e.cx1 ?? x1; cy1 = e.cy1 ?? y1;
          cx2 = e.cx2 ?? x2; cy2 = e.cy2 ?? y2;
        } else {
          const s = pos.get(e.from);
          const d = pos.get(e.to);
          if (!s || !d) continue;
          if (orient === 'LR') {
            x1 = s.x + s.w; y1 = s.y + s.h * 0.5;
            x2 = d.x - 1; y2 = d.y + d.h * 0.5;
            const dx = Math.max(20, (x2 - x1) * 0.5);
            cx1 = x1 + dx; cy1 = y1; cx2 = x2 - dx; cy2 = y2;
          } else {
            x1 = s.x + s.w * 0.5; y1 = s.y + (s.fh || s.h);
            x2 = d.x + d.w * 0.5; y2 = d.y - 1;
            const dy = Math.max(14, Math.abs(y2 - y1) * 0.48);
            cx1 = x1; cy1 = y1 + dy; cx2 = x2; cy2 = y2 - dy;
          }
        }
        const eo = ePacked * 8;
        edgeCoords[eo] = x1; edgeCoords[eo + 1] = y1;
        edgeCoords[eo + 2] = cx1; edgeCoords[eo + 3] = cy1;
        edgeCoords[eo + 4] = cx2; edgeCoords[eo + 5] = cy2;
        edgeCoords[eo + 6] = x2; edgeCoords[eo + 7] = y2;
        const bo = ePacked * 4;
        edgeBounds[bo] = Math.min(x1, cx1, cx2, x2) - 8;
        edgeBounds[bo + 1] = Math.min(y1, cy1, cy2, y2) - 8;
        edgeBounds[bo + 2] = Math.max(x1, cx1, cx2, x2) + 8;
        edgeBounds[bo + 3] = Math.max(y1, cy1, cy2, y2) + 8;

        edgeFlags[ePacked] = computeEdgeFlag(e, bucketByKey);
        edgeKeys[ePacked] = String(e.key || `${e.from}->${e.to}`);
        ePacked += 1;
      }
      edgeCount = ePacked;
      edgeKeys.length = ePacked;

      if (packed > 0) buildGrid(minX, minY, maxX, maxY);
      active = packed > 0;
    }

    function updateVisuals(scene) {
      if (destroyed) return false;
      if (!scene || !Array.isArray(scene.nodes) || !scene.nodes.length) {
        clear();
        return false;
      }
      const nodes = scene.nodes;
      const edges = Array.isArray(scene.edges) ? scene.edges : [];
      if (!active || !nodeCount || nodes.length < nodeCount) {
        setScene(scene);
        return true;
      }
      let nextKind = scene.kind === 'workspace' ? 'workspace' : 'dag';
      if (nextKind !== sceneKind) {
        setScene(scene);
        return true;
      }
      if (scene.livingGridOn !== undefined) livingGridOn = Boolean(scene.livingGridOn);
      if (scene.palette !== undefined) palette = scene.palette || null;
      if (scene.selectedKey !== undefined) selectedKey = String(scene.selectedKey || '');
      if (scene.hoveredKey !== undefined) hoveredKey = String(scene.hoveredKey || '');

      const bucketByKey = new Map();
      let matched = 0;
      for (let i = 0; i < nodes.length; i += 1) {
        const nd = nodes[i];
        if (!nd) continue;
        const idx = keyToIndex.get(String(nd.key));
        if (idx === undefined) {
          setScene(scene);
          return true;
        }
        packNodeVisual(nd, idx, bucketByKey);
        matched += 1;
      }
      if (matched !== nodeCount) {
        setScene(scene);
        return true;
      }
      if (edges.length <= edgeCount) {
        let ei = 0;
        for (let i = 0; i < edges.length && ei < edgeCount; i += 1) {
          const e = edges[i];
          if (!e) continue;
          edgeFlags[ei] = computeEdgeFlag(e, bucketByKey);
          ei += 1;
        }
      }
      return true;
    }

    function resize(nextW, nextH, dprArg) {
      if (destroyed) return;
      const w = Math.max(0, Math.floor(Number(nextW) || 0));
      const h = Math.max(0, Math.floor(Number(nextH) || 0));
      const rawDpr = Number(dprArg) || (typeof root !== 'undefined' ? root.devicePixelRatio : 1) || 1;
      const effMaxDpr = (typeof G.isLowPowerMode === 'function' && G.isLowPowerMode()) ? 1 : maxDpr;
      let nextDpr = Math.min(Math.max(rawDpr, 1), effMaxDpr);
      if (w < 1 || h < 1) {
        zeroCanvas(canvas);
        cssW = 0;
        cssH = 0;
        dpr = nextDpr;
        dprX = nextDpr;
        dprY = nextDpr;
        if (canvas.style) canvas.style.display = 'none';
        return;
      }
      if (w * h * nextDpr * nextDpr > pixelCap) {
        nextDpr = Math.min(nextDpr, Math.max(0.25, Math.sqrt(pixelCap / (w * h))));
      }
      let pw = Math.max(1, Math.round(w * nextDpr));
      let ph = Math.max(1, Math.round(h * nextDpr));
      if (pw * ph > pixelCap) {
        const shrink = Math.sqrt(pixelCap / (pw * ph));
        pw = Math.max(1, Math.floor(pw * shrink));
        ph = Math.max(1, Math.floor(ph * shrink));
      }
      if (canvas.width !== pw) canvas.width = pw;
      if (canvas.height !== ph) canvas.height = ph;
      if (canvas.style && (w !== cssW || h !== cssH)) {
        canvas.style.width = `${w}px`;
        canvas.style.height = `${h}px`;
      }
      cssW = w;
      cssH = h;
      dprX = pw / w;
      dprY = ph / h;
      dpr = Math.min(dprX, dprY);
    }

    function hitTest(worldX, worldY) {
      if (destroyed || !active || !nodeCount) return null;
      const wx = Number(worldX);
      const wy = Number(worldY);
      if (!Number.isFinite(wx) || !Number.isFinite(wy)) return null;
      for (let oi = overflowNodes.length - 1; oi >= 0; oi -= 1) {
        const i = overflowNodes[oi];
        const o = i * 4;
        if (wx >= nodeRects[o] && wx <= nodeRects[o] + nodeRects[o + 2]
          && wy >= nodeRects[o + 1] && wy <= nodeRects[o + 1] + nodeRects[o + 3]) {
          return nodeKeys[i];
        }
      }
      if (!gridCols || !gridRows) return null;
      const cx = Math.floor((wx - gridMinX) * gridInv);
      const cy = Math.floor((wy - gridMinY) * gridInv);
      if (cx < 0 || cy < 0 || cx >= gridCols || cy >= gridRows) return null;
      const cell = cy * gridCols + cx;
      const start = gridOffsets[cell];
      const end = gridOffsets[cell + 1];
      for (let p = end - 1; p >= start; p -= 1) {
        const i = gridItems[p];
        const o = i * 4;
        if (wx >= nodeRects[o] && wx <= nodeRects[o] + nodeRects[o + 2]
          && wy >= nodeRects[o + 1] && wy <= nodeRects[o + 1] + nodeRects[o + 3]) {
          return nodeKeys[i];
        }
      }
      return null;
    }

    function render(vp) {
      if (destroyed || !active || !vp) return;
      const w = Math.floor(Number(vp.width) || cssW || container.clientWidth || 0);
      const h = Math.floor(Number(vp.height) || cssH || container.clientHeight || 0);
      if (w < 1 || h < 1) return;
      resize(w, h, vp.dpr);
      if (!canvas.width || !canvas.height) return;
      if (vp.livingGridOn !== undefined) livingGridOn = Boolean(vp.livingGridOn);
      if (vp.selectedKey !== undefined) selectedKey = String(vp.selectedKey || '');
      if (vp.hoveredKey !== undefined) hoveredKey = String(vp.hoveredKey || '');
      const pointedKey = String(vp.pointedKey || '');
      const chainNodes = vp.chainNodes || null;
      const chainEdges = vp.chainEdges || null;
      const focusedKey = String(vp.focusedKey || '');
      const skipKeys = vp.skipKeys || null;

      const k = Math.max(0.05, Number(vp.k) || 1);
      const tx = typeof vp.tx === 'number' ? vp.tx : ((Number(vp.offsetLeft) || 0) - (Number(vp.scrollLeft) || 0));
      const ty = typeof vp.ty === 'number' ? vp.ty : ((Number(vp.offsetTop) || 0) - (Number(vp.scrollTop) || 0));
      if (canvas.style && canvas.style.display !== '') canvas.style.display = '';

      ctx.setTransform(dprX, 0, 0, dprY, 0, 0);
      ctx.clearRect(0, 0, w, h);
      ctx.save();
      ctx.setTransform(dprX * k, 0, 0, dprY * k, dprX * tx, dprY * ty);

      const vx0 = -tx / k - 32;
      const vy0 = -ty / k - 32;
      const vx1 = (w - tx) / k + 32;
      const vy1 = (h - ty) / k + 32;

      const surfaceBg = palette?.surfaceBg || '#0c0d16';
      const cardBg = palette?.cardBg || '#181a2a';
      const cardBorder = palette?.cardBorder || '#32344c';
      const inkFg = palette?.inkFg || '#f2f2fc';
      const mutedFg = palette?.mutedFg || '#a0a4bd';
      const edgeColors = EDGE_COLOR_DARK;
      const hasDash = typeof ctx.setLineDash === 'function';

      // 1. Zero-filter 2-pass contrast stroke halo + foreground edges
      if (edgeCount > 0) {
        ctx.lineCap = 'round';
        ctx.lineJoin = 'round';
        if (livingGridOn) {
          if (hasDash) ctx.setLineDash([]);
          ctx.beginPath();
          let anyHalo = false;
          for (let i = 0; i < edgeCount; i += 1) {
            const bo = i * 4;
            if (edgeBounds[bo + 2] < vx0 || edgeBounds[bo] > vx1 || edgeBounds[bo + 3] < vy0 || edgeBounds[bo + 1] > vy1) continue;
            const eo = i * 8;
            ctx.moveTo(edgeCoords[eo], edgeCoords[eo + 1]);
            ctx.bezierCurveTo(edgeCoords[eo + 2], edgeCoords[eo + 3], edgeCoords[eo + 4], edgeCoords[eo + 5], edgeCoords[eo + 6], edgeCoords[eo + 7]);
            anyHalo = true;
          }
          if (anyHalo) {
            ctx.globalAlpha = 0.88;
            ctx.strokeStyle = surfaceBg;
            ctx.lineWidth = Math.max(3, Math.min(7, 5 / Math.max(0.6, k)));
            ctx.stroke();
            ctx.globalAlpha = 1;
          }
        }
        const lw = Math.max(1.2, Math.min(2.6, 1.8 / Math.max(0.6, Math.min(1.5, k))));
        ctx.lineWidth = lw;
        for (let pass = 0; pass < 12; pass += 1) {
          const wantCol = pass >> 1;
          const wantDash = (pass & 1) === 1;
          let count = 0;
          for (let i = 0; i < edgeCount; i += 1) {
            const fl = edgeFlags[i];
            if ((fl & 7) !== wantCol || Boolean(fl & 16) !== wantDash) continue;
            const bo = i * 4;
            if (edgeBounds[bo + 2] < vx0 || edgeBounds[bo] > vx1 || edgeBounds[bo + 3] < vy0 || edgeBounds[bo + 1] > vy1) continue;
            if (count === 0) ctx.beginPath();
            const eo = i * 8;
            ctx.moveTo(edgeCoords[eo], edgeCoords[eo + 1]);
            ctx.bezierCurveTo(edgeCoords[eo + 2], edgeCoords[eo + 3], edgeCoords[eo + 4], edgeCoords[eo + 5], edgeCoords[eo + 6], edgeCoords[eo + 7]);
            count += 1;
          }
          if (count > 0) {
            if (hasDash) ctx.setLineDash(wantDash ? [6, 5] : []);
            ctx.strokeStyle = edgeColors[wantCol] || edgeColors[0];
            ctx.stroke();
          }
        }
        if (chainEdges && chainEdges.size > 0) {
          if (hasDash) ctx.setLineDash([]);
          ctx.beginPath();
          let chainCount = 0;
          for (let i = 0; i < edgeCount; i += 1) {
            if (!chainEdges.has(edgeKeys[i])) continue;
            const bo = i * 4;
            if (edgeBounds[bo + 2] < vx0 || edgeBounds[bo] > vx1 || edgeBounds[bo + 3] < vy0 || edgeBounds[bo + 1] > vy1) continue;
            const eo = i * 8;
            ctx.moveTo(edgeCoords[eo], edgeCoords[eo + 1]);
            ctx.bezierCurveTo(edgeCoords[eo + 2], edgeCoords[eo + 3], edgeCoords[eo + 4], edgeCoords[eo + 5], edgeCoords[eo + 6], edgeCoords[eo + 7]);
            chainCount += 1;
          }
          if (chainCount > 0) {
            ctx.strokeStyle = '#8fd3ff';
            ctx.lineWidth = Math.max(lw, 2.0);
            ctx.stroke();
          }
        }
        if (hasDash) ctx.setLineDash([]);
        if (k >= 0.45) {
          ctx.fillStyle = edgeColors[0];
          const aLen = 6;
          for (let i = 0; i < edgeCount; i += 1) {
            if (!(edgeFlags[i] & 32)) continue;
            const eo = i * 8;
            const x2 = edgeCoords[eo + 6];
            const y2 = edgeCoords[eo + 7];
            if (x2 < vx0 || x2 > vx1 || y2 < vy0 || y2 > vy1) continue;
            const ang = Math.atan2(y2 - edgeCoords[eo + 5], x2 - edgeCoords[eo + 4]);
            ctx.beginPath();
            ctx.moveTo(x2, y2);
            ctx.lineTo(x2 - aLen * Math.cos(ang - 0.45), y2 - aLen * Math.sin(ang - 0.45));
            ctx.lineTo(x2 - aLen * Math.cos(ang + 0.45), y2 - aLen * Math.sin(ang + 0.45));
            ctx.closePath();
            ctx.fill();
          }
        }
      }

      // 2. Collect visible nodes via flat Int32Array grid (stamp-deduped)
      stampSeq += 1;
      if (stampSeq === 0xffffffff) {
        seenStamp.fill(0);
        stampSeq = 1;
      }
      visIndices.length = 0;
      if (gridCols > 0 && gridRows > 0) {
        const cx0 = Math.max(0, Math.min(gridCols - 1, Math.floor((vx0 - gridMinX) * gridInv)));
        const cy0 = Math.max(0, Math.min(gridRows - 1, Math.floor((vy0 - gridMinY) * gridInv)));
        const cx1 = Math.max(0, Math.min(gridCols - 1, Math.floor((vx1 - gridMinX) * gridInv)));
        const cy1 = Math.max(0, Math.min(gridRows - 1, Math.floor((vy1 - gridMinY) * gridInv)));
        for (let cy = cy0; cy <= cy1; cy += 1) {
          const rowOff = cy * gridCols;
          for (let cx = cx0; cx <= cx1; cx += 1) {
            const cell = rowOff + cx;
            const end = gridOffsets[cell + 1];
            for (let p = gridOffsets[cell]; p < end; p += 1) {
              const idx = gridItems[p];
              if (seenStamp[idx] === stampSeq) continue;
              seenStamp[idx] = stampSeq;
              const o = idx * 4;
              if (nodeRects[o] + nodeRects[o + 2] >= vx0 && nodeRects[o] <= vx1
                && nodeRects[o + 1] + nodeRects[o + 3] >= vy0 && nodeRects[o + 1] <= vy1) {
                visIndices.push(idx);
              }
            }
          }
        }
      }
      for (let oi = 0; oi < overflowNodes.length; oi += 1) {
        const idx = overflowNodes[oi];
        if (seenStamp[idx] === stampSeq) continue;
        seenStamp[idx] = stampSeq;
        const o = idx * 4;
        if (nodeRects[o] + nodeRects[o + 2] >= vx0 && nodeRects[o] <= vx1
          && nodeRects[o + 1] + nodeRects[o + 3] >= vy0 && nodeRects[o + 1] <= vy1) {
          visIndices.push(idx);
        }
      }

      // 3. Render visible nodes (proxy or full lightweight card)
      const isProxy = k < 0.72 || visIndices.length > 64;
      const showText = k >= 0.45 && visIndices.length <= 280;
      const titleFont = '600 13px system-ui, sans-serif';
      const denseTitleFont = '600 14px system-ui, sans-serif';
      const subFont = '400 12px system-ui, sans-serif';
      const stateFont = '590 12px system-ui, sans-serif';
      const monoFont = '600 12px ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace';
      const monoRegFont = '400 12px ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace';
      ctx.textBaseline = 'middle';

      for (let vi = 0; vi < visIndices.length; vi += 1) {
        const i = visIndices[vi];
        const key = nodeKeys[i];
        if (skipKeys && skipKeys.has(key)) continue;
        const o = i * 4;
        const x = nodeRects[o];
        const y = nodeRects[o + 1];
        const nw = nodeRects[o + 2];
        const nh = nodeRects[o + 3];
        const fl = nodeFlags[i];
        const sc = fl & 15;
        const kindCode = (fl >> 4) & 3;
        const isGhost = Boolean(fl & 128);
        const accent = nodeColors[i] || STATUS_COLOR[sc] || STATUS_COLOR[0];
        const isSel = Boolean(selectedKey && key === selectedKey);
        const isHov = Boolean(hoveredKey && key === hoveredKey);
        const isFoc = Boolean(focusedKey && key === focusedKey);
        const isPointed = Boolean(pointedKey && key === pointedKey);
        const isChain = Boolean(chainNodes && chainNodes.has(key));

        const mf = nodeMetaFlags[i] || 0;
        const isTask = Boolean(kindCode === 0 && (mf & 64));
        const isWs = kindCode === 3;
        const isSup = sc === 6;
        const dagGhost = isGhost && !isWs;
        const isLit = isSel || isHov || isFoc || isChain || isPointed;
        const stateInk = STATUS_TEXT_COLOR[sc] || mutedFg;

        // Keep DAG ghost surfaces opaque (differentiated via fill, dashed border, and muted ink)
        // so bright plasma cannot bleed behind text; leave workspace nodes unchanged.
        ctx.globalAlpha = (isGhost && isWs) ? 0.56 : 1;
        if (kindCode === 2) drawHex(ctx, x, y, nw, nh);
        else drawRoundRect(ctx, x, y, nw, nh, (isWs || kindCode === 1 || (fl & 64)) ? 10 : 7);
        ctx.fillStyle = dagGhost ? (isSup ? SUPERSEDED_CARD_BG : GHOST_CARD_BG) : cardBg;
        ctx.fill();
        ctx.lineWidth = (isSel || isHov || isFoc || isPointed) ? 2 : isChain ? 1.75 : 1;
        ctx.strokeStyle = isLit ? '#8fd3ff' : dagGhost ? (isSup ? SUPERSEDED_CARD_BORDER : GHOST_CARD_BORDER) : cardBorder;
        const dashedGhost = dagGhost && !isLit && hasDash;
        if (dashedGhost) ctx.setLineDash([4, 3]);
        ctx.stroke();
        if (dashedGhost) ctx.setLineDash([]);

        // Status / element stripe (preserve 0.56 alpha on non-task ghost stripes).
        if (dagGhost && !isTask) ctx.globalAlpha = 0.56;
        ctx.fillStyle = accent;
        if (isWs) {
          ctx.fillRect(x + 2, y + 6, 4, Math.max(4, nh - 12));
          const prog = nodeProg[i];
          if (prog > 0) {
            ctx.fillStyle = 'rgba(148,163,184,0.18)';
            ctx.fillRect(x + 12, y + 6, Math.max(4, nw - 24), 4);
            ctx.fillStyle = accent;
            ctx.fillRect(x + 12, y + 6, Math.max(2, ((nw - 24) * prog) / 100), 4);
          }
        } else if (kindCode !== 2) {
          ctx.fillRect(x, y + 2, isProxy ? 4 : 3, Math.max(4, nh - 4));
          if (!isProxy && (fl & 64)) {
            ctx.fillRect(x + 2, y, Math.max(4, nw - 4), 4);
          }
        }
        if (dagGhost && !isTask) ctx.globalAlpha = 1;

        if (showText) {
          const isDenseTaskCard = !isProxy && kindCode === 0 && (fl & 64) && nh >= 96 && (mf & 1);
          if (isDenseTaskCard) {
            const padX = 14;
            const shelfY = y + Math.round((nh * 85) / 114);
            const shelfH = Math.max(20, (y + nh) - shelfY);
            ctx.fillStyle = 'rgba(7,11,21,0.78)';
            ctx.fillRect(x + 3, shelfY, Math.max(4, nw - 5), Math.max(4, shelfH - 2));
            ctx.fillStyle = 'rgba(242,242,252,0.10)';
            ctx.fillRect(x + 1, shelfY, Math.max(4, nw - 2), 1);

            const avail = Math.max(24, nw - padX * 2);
            const title = clipLabel(nodeTitles[i], avail, 7.8);
            if (title) {
              ctx.fillStyle = dagGhost ? (isSup ? SUPERSEDED_TITLE_FG : GHOST_TITLE_FG) : inkFg;
              ctx.font = denseTitleFont;
              ctx.fillText(title, x + padX, y + Math.round((nh * 25) / 114));
            }
            const stateTxt = clipLabel(nodeSubs[i], avail - 14, 7.0);
            const stateY = y + Math.round((nh * 48) / 114);
            if (!isGhost) {
              ctx.fillStyle = accent;
              if (typeof ctx.arc === 'function') {
                ctx.beginPath();
                ctx.arc(x + padX + 3.5, stateY, 3, 0, Math.PI * 2);
                ctx.fill();
              } else {
                ctx.fillRect(x + padX, stateY - 3, 6, 6);
              }
            }
            if (stateTxt) {
              ctx.fillStyle = stateInk;
              ctx.font = stateFont;
              ctx.fillText(stateTxt, x + padX + (isGhost ? 0 : 12), stateY);
            }

            const row3Y = y + Math.round((nh * 67) / 114);
            const hostTxt = nodeHost[i];
            let hostRes = 0;
            if (hostTxt) {
              const hLbl = clipLabel(`☁ ${hostTxt}`, 104, 7.4);
              const hW = Math.max(44, Math.round(hLbl.length * 7.4 + 12));
              const hx = x + nw - padX - hW;
              drawRoundRect(ctx, hx, row3Y - 9, hW, 18, 4);
              ctx.fillStyle = '#161d2c';
              ctx.fill();
              ctx.strokeStyle = '#4a5570';
              ctx.lineWidth = 1;
              ctx.stroke();
              ctx.fillStyle = '#c9d2e4';
              ctx.font = monoFont;
              ctx.fillText(hLbl, hx + 6, row3Y);
              hostRes = hW + 6;
            }
            if (nodeRow3[i]) {
              const isWhy = Boolean(mf & 2);
              const r3Txt = clipLabel(nodeRow3[i], Math.max(16, avail - hostRes), isWhy ? 6.8 : 7.5);
              if (r3Txt) {
                ctx.fillStyle = isWhy
                  ? (sc === 10 ? '#ffd2b3' : sc === 5 ? '#ffc2cc' : '#c3ccdf')
                  : mutedFg;
                ctx.font = isWhy ? subFont : monoRegFont;
                ctx.fillText(r3Txt, x + padX, row3Y);
              }
            }

            const meterY = y + Math.round((nh * 77) / 114);
            const trackW = Math.max(8, nw - padX * 2);
            ctx.fillStyle = 'rgba(255,255,255,0.13)';
            ctx.fillRect(x + padX, meterY, trackW, 4);
            if (mf & 4) {
              ctx.fillStyle = accent;
              ctx.fillRect(x + padX, meterY, trackW, 4);
            } else if (mf & 8) {
              ctx.fillStyle = accent;
              ctx.fillRect(x + padX, meterY, Math.max(20, Math.round(trackW * 0.36)), 4);
            }

            const footY = y + Math.round((nh * 101) / 114);
            const rightEdge = x + nw - padX;
            const shieldSlotW = 54;
            if (nodeWit[i]) {
              const wStr = nodeWit[i];
              const isDisFail = Boolean((mf & 16) || (mf & 32));
              if (!isDisFail) {
                const wW = Math.max(44, Math.round(wStr.length * 7.4 + 20));
                const wx = rightEdge - wW;
                drawRoundRect(ctx, wx, footY - 9, wW, 18, 4);
                ctx.fillStyle = 'rgba(24,26,42,0.85)';
                ctx.fill();
                ctx.strokeStyle = accent;
                ctx.lineWidth = 1;
                ctx.stroke();
                ctx.fillStyle = stateInk;
                ctx.font = monoFont;
                ctx.fillText(wStr, wx + 8, footY);
              } else {
                const wW = wStr === 'Dissent' ? 54 : 50;
                ctx.fillStyle = '#ff97a5';
                ctx.font = stateFont;
                ctx.fillText(wStr, rightEdge - wW + 8, footY);
              }
            }
            if (nodeGen[i]) {
              const gW = Math.max(26, Math.round(nodeGen[i].length * 7.4 + 12));
              const gx = rightEdge - shieldSlotW - 6 - gW;
              const isRec = sc === 11;
              const isInp = sc === 10;
              const isErr = sc === 5 || Boolean(mf & 16);
              drawRoundRect(ctx, gx, footY - 9, gW, 18, 4);
              ctx.fillStyle = isRec ? 'rgba(49,246,225,0.16)' : isInp ? 'rgba(255,149,81,0.16)' : isErr ? 'rgba(255,83,109,0.16)' : '#161d2c';
              ctx.fill();
              ctx.strokeStyle = isRec ? '#31f6e1' : isInp ? '#ff9551' : isErr ? '#ff536d' : '#4a5570';
              ctx.lineWidth = 1;
              ctx.stroke();
              ctx.fillStyle = isRec ? '#31f6e1' : isInp ? '#ff9551' : isErr ? '#ff97a5' : '#c9d2e4';
              ctx.font = monoFont;
              ctx.fillText(nodeGen[i], gx + 6, footY);
            }
            if (nodeElapsed[i]) {
              const eStr = clipLabel(nodeElapsed[i], Math.max(24, avail - shieldSlotW - 40), 7.5);
              if (eStr) {
                ctx.fillStyle = mutedFg;
                ctx.font = monoRegFont;
                ctx.fillText(eStr, x + padX, footY);
              }
            }
          } else {
            const padX = kindCode === 2 ? 16 : 12;
            const avail = nw - padX * 2;
            const title = clipLabel(nodeTitles[i], avail, 7.6);
            if (title) {
              ctx.fillStyle = dagGhost ? (isSup ? SUPERSEDED_TITLE_FG : GHOST_TITLE_FG) : inkFg;
              ctx.font = titleFont;
              const tyPos = (!isProxy && nh >= 48 && nodeSubs[i]) ? (y + Math.min(26, nh * 0.36)) : (y + nh * 0.5);
              ctx.fillText(title, x + padX, tyPos);
            }
            if (!isProxy && nh >= 48 && nodeSubs[i]) {
              const sub = clipLabel(nodeSubs[i], avail, 6.8);
              if (sub) {
                ctx.fillStyle = mutedFg;
                ctx.font = subFont;
                ctx.fillText(sub, x + padX, y + Math.min(46, nh * 0.68));
              }
            }
          }
        }
      }
      ctx.globalAlpha = 1;
      ctx.restore();
      draws += 1;
    }

    function cancelPendingDraw() {
      if (drawRaf && typeof root.cancelAnimationFrame === 'function') {
        root.cancelAnimationFrame(drawRaf);
      }
      drawRaf = 0;
      pendingVp = null;
    }

    function requestDraw(vp) {
      if (destroyed || !active || !vp) return;
      pendingVp = vp;
      if (drawRaf) return;
      if (typeof root.requestAnimationFrame === 'function') {
        drawRaf = root.requestAnimationFrame(() => {
          drawRaf = 0;
          const next = pendingVp;
          pendingVp = null;
          if (!destroyed && active && next) render(next);
        });
      } else {
        const next = pendingVp;
        pendingVp = null;
        render(next);
      }
    }

    function clear() {
      cancelPendingDraw();
      zeroCanvas(canvas);
      if (canvas.style) canvas.style.display = 'none';
      cssW = 0;
      cssH = 0;
      resetBuffers();
    }

    function destroy() {
      if (destroyed) return;
      destroyed = true;
      clear();
      if (typeof canvas.remove === 'function') canvas.remove();
      else canvas.parentNode?.removeChild?.(canvas);
      ctx = null;
    }

    return {
      isSupported: true,
      canvas,
      setScene,
      updateVisuals,
      render,
      requestDraw,
      hitTest,
      resize,
      release: clear,
      clear,
      destroy,
      getStats: () => ({
        active,
        isSupported: true,
        nodeCount,
        edgeCount,
        backingW: canvas.width || 0,
        backingH: canvas.height || 0,
        draws,
      }),
    };
  }

  const NOOP = () => {};
  let overlayHostSeq = 0;

  function readInitialBgTheme() {
    let raw = N.ui?.getGraphBgTheme?.() || N.store?.getState?.()?.prefs?.graphBgTheme || '';
    if (!raw && G.LA_STORAGE_KEY) {
      try { raw = root.localStorage?.getItem?.(G.LA_STORAGE_KEY) || ''; } catch (_) {}
    }
    return typeof G.normalizeGraphBgTheme === 'function' ? G.normalizeGraphBgTheme(raw) : (raw || 'titanium');
  }

  function makeNoopLivingGrid() {
    const normTex = (v) => (typeof G.normalizeGraphBgTexture === 'function' ? G.normalizeGraphBgTexture(v) : (v || 'ascii'));
    const normPools = (v) => (typeof G.normalizeGraphStatePools === 'function' ? G.normalizeGraphStatePools(v) : v !== false);
    return {
      syncViewport: NOOP, syncGraph: NOOP, onPointerMove: NOOP, onPointerLeave: NOOP,
      emitPulse: NOOP, injectSlosh: NOOP, resize: NOOP, releaseNow: NOOP,
      setTheme: NOOP, getTheme: readInitialBgTheme, setTexture: NOOP,
      getTexture: () => normTex(G.currentGraphBgTexture),
      setStatePools: NOOP, getStatePools: () => normPools(N.store?.getState?.()?.prefs?.graphStatePools),
      destroy: NOOP,
    };
  }

  function dockPagesKey(d) {
    if (!d?.branches?.length) return '';
    const getPage = G.getDockBranchPage;
    let out = '';
    for (let i = 0; i < d.branches.length; i += 1) {
      const b = d.branches[i];
      const p = Number.isFinite(b.page) ? Math.floor(b.page) : (typeof getPage === 'function' ? getPage(b.swarmId) : 0);
      if (p) out += `${b.swarmId}@${p},`;
      if (b.expanded && b.tasks?.length) {
        for (let j = 0; j < b.tasks.length; j += 1) if (b.tasks[j].dock) out += dockPagesKey(b.tasks[j].dock);
      }
      if (b.orphanDock) out += dockPagesKey(b.orphanDock);
    }
    return out;
  }

  function dockStructKey(d) {
    if (!d) return '';
    const branches = d.branches || [];
    let bPart = '';
    for (let i = 0; i < branches.length; i += 1) {
      const b = branches[i];
      let sub = '';
      if (b.expanded && Array.isArray(b.tasks)) {
        for (let j = 0; j < b.tasks.length; j += 1) {
          const td = b.tasks[j]?.dock;
          if (td) sub += `${j}:${dockStructKey(td)},`;
        }
      }
      const oSub = (b.expanded && b.orphanDock) ? `o:${dockStructKey(b.orphanDock)}` : '';
      bPart += `${i ? ',' : ''}${b.swarmId}:${b.expanded ? 1 : 0}:${b.loading ? 1 : 0}:${(b.tasks || []).length}:${(b.descendantCount || 0) > 1 ? 1 : 0}:${(b.taskCount || b.subtreeTaskCount || 0) > 0 ? 1 : 0}:${(b.orphanTasks || []).length}${sub ? `{${sub}}` : ''}${oSub}`;
    }
    const pk = dockPagesKey(d);
    return `${d.foldedExpanded ? 1 : 0}:${(d.foldedDone || []).length}:${bPart}${pk ? `|p:${pk}` : ''}`;
  }

  function computeDockLayoutSig(nodes) {
    let out = '';
    for (let i = 0; i < nodes.length; i += 1) {
      const n = nodes[i];
      const d = n.dock;
      if (!d) continue;
      out += (out ? ';' : '') + `${n.key}=${dockStructKey(d)}`;
    }
    return out;
  }

  const edgeEndpointSig = (s, d, orient) => `${s.x},${s.y},${s.w},${s.h},${s.fh || s.h},${s.belowSibling ? 1 : 0}|${d.x},${d.y},${d.w},${d.h},${d.aboveSibling ? 1 : 0}|${orient}`;

  function detachEl(el) {
    if (!el) return;
    if (typeof el.remove === 'function') el.remove();
    else el.parentNode?.removeChild?.(el);
  }

  function createGyroOverlayBridge({ prefix, viewport, getState }) {
    const hostKey = `graph-${prefix || 'g'}-${++overlayHostSeq}`;
    const scratch = [];
    let canvas = null;
    let supported = null;
    let active = false;
    let rafId = 0;

    const isSupported = () => {
      if (supported !== null) return supported;
      if (!G.HAS_CANVAS || typeof N.gyro?.setOverlayHost !== 'function' || typeof document?.createElement !== 'function') {
        return (supported = false);
      }
      try {
        const cv = document.createElement('canvas');
        const ctx = cv.getContext?.('2d');
        if (ctx && typeof ctx.translate === 'function' && typeof ctx.setTransform === 'function' && typeof ctx.clearRect === 'function') {
          cv.className = 'gyro-overlay-canvas';
          cv.setAttribute?.('aria-hidden', 'true');
          if (cv.style) cv.style.display = 'none';
          zeroCanvas(cv);
          canvas = cv;
          return (supported = true);
        }
        zeroCanvas(cv);
      } catch (_) {}
      return (supported = false);
    };

    const collectEntries = () => {
      scratch.length = 0;
      const st = getState();
      if (!active || st.destroyed) return scratch;
      const vw = Math.max(0, st.containerW || viewport.clientWidth || 0);
      const vh = Math.max(0, st.viewH || viewport.clientHeight || 0);
      const sl = viewport.scrollLeft || 0;
      const sr = viewport.scrollTop || 0;
      const k = st.k;
      for (const [key, el] of st.nodeEls) {
        const refs = el._refs;
        const ob = refs?.overlayBadge;
        if (!ob || refs.isProxy) continue;
        const box = st.pos.get(key);
        if (!box) continue;
        const sz = Math.max(12, Math.round((ob.size * k) / 4) * 4);
        const x = st.offL + (box.x + (refs.overlayX || 0)) * k - sl;
        const y = st.offT + (box.y + (refs.overlayY || 0)) * k - sr;
        if (x + sz < 0 || y + sz + 6 < 0 || x - 6 > vw || y > vh) continue;
        scratch.push({
          key, elKey: ob.elKey, provider: ob.provider || '', tipOpen: Boolean(st.tipNodeKey && st.tipNodeKey === key),
          x, y, size: sz, seed: ob.seed || key,
          priority: (refs.overlayPrio || 0) + (key === st.selectedKey ? 1000 : 0) + (key === st.hoveredNodeKey ? 400 : 0) + 500,
        });
      }
      return scratch;
    };

    const clear = (removeNode = false) => {
      if (rafId && typeof root.cancelAnimationFrame === 'function') { root.cancelAnimationFrame(rafId); rafId = 0; }
      scratch.length = 0;
      if (active) {
        active = false;
        N.gyro?.clearOverlayHost?.(hostKey);
      }
      if (canvas?.style) canvas.style.display = 'none';
      if (removeNode && canvas) {
        detachEl(canvas);
        canvas = null;
        supported = null;
      }
    };

    const sync = (nodeEls) => {
      if (getState().destroyed || !isSupported()) return clear(false);
      let any = false;
      for (const el of nodeEls.values()) {
        if (el._refs?.overlayBadge && !el._refs.isProxy) { any = true; break; }
      }
      if (!any || !canvas) return clear(false);
      const surface = viewport.parentElement || viewport;
      if (canvas.parentNode !== surface) surface.appendChild(canvas);
      if (canvas.style && canvas.style.display !== '') canvas.style.display = '';
      active = true;
      N.gyro.setOverlayHost(hostKey, canvas, collectEntries);
    };

    const scheduleTick = () => {
      if (!active || rafId || getState().destroyed) return;
      if (typeof root.requestAnimationFrame === 'function') {
        rafId = root.requestAnimationFrame(() => {
          rafId = 0;
          if (active && !getState().destroyed) N.gyro?.tickOverlay?.(hostKey);
        });
      } else {
        N.gyro?.tickOverlay?.(hostKey);
      }
    };

    return { isSupported, isActive: () => active, sync, scheduleTick, clear, hostKey };
  }

  function createGraphCanvasHost(viewport) {
    let scene = null;
    const ensure = () => {
      if (scene) return scene;
      const factory = G.createCanvasGraphScene || createCanvasGraphScene;
      scene = factory({ container: viewport.parentElement || viewport, viewport, className: 'dag-canvas-layer', maxDpr: 1.5 });
      return scene;
    };
    let auroraPalette;
    function palette() {
      const html = root.document?.documentElement;
      if (!html || typeof root.getComputedStyle !== 'function') return null;
      if (!auroraPalette) {
        const styles = root.getComputedStyle(html);
        if (typeof styles?.getPropertyValue !== 'function') return null;
        const color = key => styles.getPropertyValue('--fb-' + key).trim();
        auroraPalette = {surfaceBg:color('bg'), cardBg:color('card'), cardBorder:color('border'),
          inkFg:color('fg'), mutedFg:color('muted-fg')};
      }
      return auroraPalette;
    }
    return {
      ensureSupported: () => Boolean(ensure()?.isSupported),
      setScene(payload) { ensure()?.setScene({ kind: 'dag', theme: 'dark', palette: palette(), ...payload }); },
      updateVisuals(payload) { return ensure()?.updateVisuals?.({ kind: 'dag', theme: 'dark', palette: palette(), ...payload }) ?? false; },
      render(vp) { scene?.isSupported && scene.render({ scrollLeft: viewport.scrollLeft || 0, scrollTop: viewport.scrollTop || 0, theme: 'dark', ...vp }); },
      requestDraw(vp) { scene?.isSupported && (scene.requestDraw ? scene.requestDraw({ scrollLeft: viewport.scrollLeft || 0, scrollTop: viewport.scrollTop || 0, theme: 'dark', ...vp }) : scene.render({ scrollLeft: viewport.scrollLeft || 0, scrollTop: viewport.scrollTop || 0, theme: 'dark', ...vp })); },
      hitTest(clientX, clientY, offL, offT, k) {
        if (!scene?.isSupported) return null;
        const r = viewport.getBoundingClientRect();
        const inv = 1 / Math.max(0.05, k);
        return scene.hitTest(
          (clientX - r.left + (viewport.scrollLeft || 0) - offL) * inv,
          (clientY - r.top + (viewport.scrollTop || 0) - offT) * inv
        );
      },
      clear() { scene?.clear?.(); },
      release() { scene?.release?.(); },
      destroy() { scene?.destroy?.(); scene = null; },
      getStats: () => scene?.getStats?.() || null,
    };
  }

  function buildAdjacencyMaps(edges) {
    const adjUp = new Map();
    const adjDown = new Map();
    for (let i = 0; i < edges.length; i += 1) {
      const e = edges[i];
      let u = adjUp.get(e.to);
      if (!u) { u = []; adjUp.set(e.to, u); }
      u.push(e);
      let d = adjDown.get(e.from);
      if (!d) { d = []; adjDown.set(e.from, d); }
      d.push(e);
    }
    return { adjUp, adjDown };
  }

  function buildLayerIndex(layers) {
    const idx = new Map();
    for (let li = 0; li < layers.length; li += 1) {
      const l = layers[li];
      for (let si = 0; si < l.length; si += 1) idx.set(l[si].key, [li, si]);
    }
    return idx;
  }

  function buildGraphControlsHTML({ showFollow, followActive, showReset, showCollapse, showOrient, orientation, showLegend, showZoom }) {
    const parts = [];
    const btn = (gc, cls, txt, extra = '') => `<button type="button" class="gc-btn${cls}" data-gc="${gc}"${extra}>${txt}</button>`;
    if (showFollow) parts.push(btn('follow', followActive ? ' active' : '', 'Follow active', ` aria-pressed="${followActive}" title="Follow active node"`));
    if (showReset) parts.push(btn('reset', '', 'Recenter', ' title="Reset viewport"'));
    if (showCollapse) parts.push(btn('collapse', '', 'Collapse', ' title="Collapse expanded groups"'));
    if (showOrient) parts.push(btn('orient', '', orientation === 'LR' ? '↓ TD' : '→ LR', ` title="Switch layout to ${orientation === 'LR' ? 'top-down' : 'left-to-right'}"`));
    if (showLegend) parts.push(btn('legend', '', '?', ' aria-label="Toggle edge legend" title="Edge legend"'));
    if (showZoom) {
      if (parts.length) parts.push('<span class="gc-sep" aria-hidden="true"></span>');
      parts.push(
        btn('out', '', '−', ' aria-label="Zoom out" title="Zoom out"'),
        btn('in', '', '+', ' aria-label="Zoom in" title="Zoom in"'),
        btn('reset-icon', '', '⊡', ' aria-label="Reset zoom" title="Reset zoom"')
      );
    }
    return parts.join('');
  }

  function walkGraphChain(anchor, adjUp, adjDown) {
    const activeNodes = new Set([anchor]);
    const activeEdges = new Set();
    const walk = (map, fld) => {
      const q = [anchor];
      const seen = new Set([anchor]);
      for (let qi = 0; qi < q.length; qi += 1) {
        const list = map.get(q[qi]);
        if (!list) continue;
        for (let i = 0; i < list.length; i += 1) {
          const e = list[i];
          activeEdges.add(e.key);
          const next = e[fld];
          activeNodes.add(next);
          if (seen.has(next)) continue;
          seen.add(next);
          q.push(next);
        }
      }
    };
    walk(adjUp, 'from');
    walk(adjDown, 'to');
    return { activeNodes, activeEdges };
  }

  Object.assign(G, {
    createCanvasGraphScene,
    createGyroOverlayBridge,
    createGraphCanvasHost,
    readInitialBgTheme,
    makeNoopLivingGrid,
    computeDockLayoutSig,
    dockStructKey,
    edgeEndpointSig,
    buildAdjacencyMaps,
    buildLayerIndex,
    buildGraphControlsHTML,
    walkGraphChain,
  });
})(typeof window !== 'undefined' ? window : globalThis);
