/* 06_workspace_graph_render.js — Workspace Constellation Scenes, HUD & Viewport Controller */
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const {
    MINI_DAG_TASK_CAP,
    safeNum, clamp, trimText, formatTok, formatPct,
    svgNode, htmlNode, clearChildren,
    resolveStatusStyle, buildOrbGroup, buildDiveButton, buildProgressCrown, updateProgressCrown,
    normalizeWorkspaceGraph, computeFocusState,
    measureMiniDagHeight, renderNestedMiniDag, updateNestedMiniDag, buildPeerDock, buildCrossLinkArc, appendArrowMarkers,
  } = N._wsGraphInternals;

  const METRO_WAVE_PILL_CAP = 5;
  const METRO_WAVE_COL_CAP = 32;
  const WS_SVG_SWARM_WINDOW = 12;
  const WS_SVG_LINK_CAP = 48;
  const WS_MANY_EDGES_THRESHOLD = 20;
  const mountMap = new WeakMap();
  let mountSeq = 0;
  let lastContainer = null;

  function selectSwarmWindow(swarms, focusId) {
    if (swarms.length <= WS_SVG_SWARM_WINDOW) return { visible: swarms, hidden: 0 };
    const visible = swarms.slice(0, WS_SVG_SWARM_WINDOW);
    if (focusId && !visible.some((s) => s.swarm_id === focusId)) {
      const focused = swarms.find((s) => s.swarm_id === focusId);
      if (focused) visible[WS_SVG_SWARM_WINDOW - 1] = focused;
    }
    return { visible, hidden: swarms.length - visible.length };
  }

  function appendSwarmOverflowBanner(parent, x, y, width, hidden) {
    if (hidden <= 0) return 0;
    const h = 38;
    const g = svgNode('g', { class: 'ws-swarm-overflow', 'data-ws-swarm-overflow': String(hidden) });
    g.appendChild(svgNode('rect', {
      x, y, width, height: h, rx: 10,
      fill: 'rgba(148, 163, 184, 0.12)', stroke: 'rgba(148, 163, 184, 0.35)', 'stroke-width': 1.1,
    }));
    g.appendChild(svgNode('text', {
      x: x + width / 2, y: y + 23, 'text-anchor': 'middle', class: 'ws-svg-muted', 'font-size': 12,
    }, `+${hidden} more swarms — open Switcher or focus a swarm to inspect`));
    parent.appendChild(g);
    return h + 16;
  }

  function computeMetroWaves(swarms, waveOffset = 0) {
    let maxWave = 0;
    const waveSet = new Set();
    for (const sw of swarms) {
      for (const n of sw.nodes) {
        const w = Math.max(0, Math.floor(safeNum(n.wave, 0)));
        waveSet.add(w);
        if (w > maxWave) maxWave = w;
      }
    }
    if (maxWave < METRO_WAVE_COL_CAP) {
      const cols = [];
      const colIndexByWave = new Map();
      for (let w = 0; w <= maxWave; w += 1) {
        cols.push(w);
        colIndexByWave.set(w, w);
      }
      return { cols, hiddenTotal: 0, colIndexByWave };
    }
    const distinct = Array.from(waveSet).sort((a, b) => a - b);
    if (!distinct.length) distinct.push(0);
    const maxOff = Math.max(0, distinct.length - METRO_WAVE_COL_CAP);
    const off = clamp(Math.floor(safeNum(waveOffset, 0)), 0, maxOff);
    const cols = distinct.slice(off, off + METRO_WAVE_COL_CAP);
    const colIndexByWave = new Map();
    cols.forEach((w, i) => colIndexByWave.set(w, i));
    return { cols, hiddenTotal: Math.max(0, distinct.length - cols.length), colIndexByWave };
  }

  function buildPortalsScene(world, model, focus, viewportW, uid, markerIds) {
    const { visible: swarms, hidden: hiddenSwarms } = selectSwarmWindow(model.swarms, focus.focusId);
    const cols = (swarms.length > 1 && viewportW >= 820) ? 2 : 1;
    const margin = 32;
    const colGap = 88;
    const rowGap = 68;
    const headerH = 72;
    const padX = 18;
    const padBottom = 18;

    const prepared = swarms.map((sw, idx) => {
      const waveSet = new Set(sw.nodes.map((n) => n.wave));
      const rawWaveCount = Math.max(1, waveSet.size);
      const effWaveCount = sw.nodes.length > MINI_DAG_TASK_CAP ? Math.min(rawWaveCount, 4) : rawWaveCount;
      const minForWaves = padX * 2 + effWaveCount * 156 + Math.max(0, effWaveCount - 1) * 24;
      const baseW = cols === 1 ? clamp(viewportW - margin * 2, 460, 740) : 480;
      const cardW = Math.max(baseW, minForWaves);
      const miniH = measureMiniDagHeight(sw);
      const cardH = headerH + miniH + padBottom;
      return { sw, idx, cardW, cardH };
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
    const portalRefs = [];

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

      const glassEl = svgNode('rect', {
        x,
        y,
        width: w,
        height: h,
        rx: 16,
        class: 'ws-portal-glass',
        stroke: isFocused ? sw.element.colors[0] : 'rgba(148, 163, 184, 0.28)',
        'stroke-width': isFocused ? 2 : 1.2,
      });
      portal.appendChild(glassEl);
      const crownEl = buildProgressCrown(x + 12, y + 8, w - 24, 6, sw, `${uid}-crown-${idx}`);
      portal.appendChild(crownEl);
      portal.appendChild(buildOrbGroup(x + 36, y + 40, 18, sw.element));

      const titleLimit = Math.max(16, Math.floor((w - 178) / 8.2));
      const titleEl = svgNode('text', {
        x: x + 64,
        y: y + 36,
        class: 'ws-portal-title',
        'font-size': 15,
        'font-weight': 700,
      }, trimText(sw.title, titleLimit));
      portal.appendChild(titleEl);

      const metaParts = [
        formatPct(sw.effective_pct),
        `${sw.done_tasks}/${sw.total_tasks} tasks`,
        `${sw.active_agents}/${sw.total_agents} ag`,
        formatTok(sw.total_tokens),
      ];
      if (sw.branch) metaParts.push(trimText(sw.branch, 18));
      const metaLimit = Math.max(24, Math.floor((w - 176) / 6.8));
      const metaEl = svgNode('text', {
        x: x + 64,
        y: y + 56,
        class: 'ws-portal-meta',
        'font-size': 12,
      }, trimText(metaParts.join(' · '), metaLimit));
      portal.appendChild(metaEl);

      portal.appendChild(buildDiveButton(x + w - 94, y + 24, sw.swarm_id));

      const miniWrap = renderNestedMiniDag(sw, x + padX, y + headerH, w - padX * 2);
      portal.appendChild(miniWrap.group);
      portalRefs.push({
        swarmId: sw.swarm_id,
        color: sw.element.colors[0],
        portalEl: portal,
        glassEl,
        titleEl,
        titleLimit,
        metaEl,
        metaLimit,
        crownEl,
        miniGroupEl: miniWrap.group,
      });
      portalLayer.appendChild(portal);
    });

    const totalGridW = accX - colGap - margin;
    const dockW = Math.max(520, totalGridW);
    let dockStartY = swarms.length ? (accY - rowGap + 24) : margin;
    dockStartY += appendSwarmOverflowBanner(portalLayer, margin, dockStartY, dockW, hiddenSwarms);
    const dock = buildPeerDock(model, margin, dockStartY, dockW, anchors, uid);

    const linksLayer = svgNode('g', { class: 'ws-links-layer' });
    const pairSlots = new Map();
    const linkArcs = [];
    model.links.forEach((lnk, idx) => {
      if (linkArcs.length >= WS_SVG_LINK_CAP) return;
      const src = anchors.get(lnk.from);
      const dst = anchors.get(lnk.to);
      if (!src || !dst || lnk.from === lnk.to) return;
      const pairKey = [lnk.from, lnk.to].sort().join('\0');
      const slot = pairSlots.get(pairKey) || 0;
      pairSlots.set(pairKey, slot + 1);
      const arcEl = buildCrossLinkArc(lnk, idx, src, dst, focus, 'portals', slot, markerIds);
      linkArcs.push({ idx, el: arcEl });
      linksLayer.appendChild(arcEl);
    });

    world.appendChild(linksLayer);
    world.appendChild(portalLayer);
    world.appendChild(dock.group);

    return {
      width: Math.max(totalGridW + margin * 2, dock.width + margin * 2),
      height: dockStartY + dock.height + margin,
      portalRefs,
      metroRefs: null,
      linkArcs,
    };
  }

  function buildMetroScene(world, model, focus, viewportW, uid, markerIds, waveOffset = 0) {
    const { visible: swarms, hidden: hiddenSwarms } = selectSwarmWindow(model.swarms, focus.focusId);
    const waveInfo = computeMetroWaves(swarms, waveOffset);
    const waveList = waveInfo.cols;
    const hasWaveOverflow = waveInfo.hiddenTotal > 0;
    const waveCols = waveList.length + (hasWaveOverflow ? 1 : 0);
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
    }, `SWARMS (${model.swarms.length})`));

    for (let ci = 0; ci < waveList.length; ci += 1) {
      const cx = matrixLeft + ci * (colW + colGap);
      headerGroup.appendChild(svgNode('text', {
        x: cx + colW / 2,
        y: margin + 27,
        'text-anchor': 'middle',
        class: 'ws-metro-col-title',
        'font-size': 12,
        'font-weight': 700,
      }, `WAVE ${waveList[ci]}`));
    }
    if (hasWaveOverflow) {
      const cx = matrixLeft + waveList.length * (colW + colGap);
      headerGroup.appendChild(svgNode('text', {
        x: cx + colW / 2,
        y: margin + 27,
        'text-anchor': 'middle',
        class: 'ws-metro-col-title ws-metro-overflow-title',
        'data-ws-metro-overflow': String(waveInfo.hiddenTotal),
        'font-size': 12,
        'font-weight': 700,
      }, `+${waveInfo.hiddenTotal} waves`));
    }

    const rowLayouts = [];
    let curY = margin + headerH + 14;
    for (const sw of swarms) {
      const byWave = new Map();
      const capWavePills = sw.nodes.length > MINI_DAG_TASK_CAP;
      let maxInWave = 1;
      let laneOverflow = 0;
      for (const n of sw.nodes) {
        if (!waveInfo.colIndexByWave.has(n.wave)) {
          laneOverflow += 1;
          continue;
        }
        if (!byWave.has(n.wave)) byWave.set(n.wave, []);
        byWave.get(n.wave).push(n);
      }
      for (const list of byWave.values()) {
        const visCount = capWavePills && list.length > METRO_WAVE_PILL_CAP ? (METRO_WAVE_PILL_CAP + 1) : list.length;
        maxInWave = Math.max(maxInWave, visCount);
      }
      const laneH = Math.max(106, lanePadY * 2 + maxInWave * pillH + Math.max(0, maxInWave - 1) * pillGap);
      rowLayouts.push({ sw, y: curY, h: laneH, byWave, capWavePills, laneOverflow });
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
    const metroRefs = [];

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
        'data-ws-swarm-id': sw.swarm_id,
      });

      const laneBg = svgNode('rect', {
        x: margin,
        y: row.y,
        width: laneTotalW,
        height: row.h,
        rx: 14,
        class: 'ws-metro-lane-bg',
        stroke: isFocused ? sw.element.colors[0] : 'rgba(148, 163, 184, 0.22)',
        'stroke-width': isFocused ? 2 : 1.1,
      });
      lane.appendChild(laneBg);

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
      const pillRefs = new Map();
      rail.appendChild(buildOrbGroup(margin + 30, row.y + 34, 15, sw.element));
      const mTitleEl = svgNode('text', {
        x: margin + 54,
        y: row.y + 30,
        class: 'ws-portal-title',
        'font-size': 14,
        'font-weight': 700,
      }, trimText(sw.title, 22));
      rail.appendChild(mTitleEl);
      const mMetaEl = svgNode('text', {
        x: margin + 54,
        y: row.y + 49,
        class: 'ws-portal-meta',
        'font-size': 12,
      }, trimText(`${formatPct(sw.effective_pct)} · ${sw.done_tasks}/${sw.total_tasks} · ${formatTok(sw.total_tokens)}`, 27));
      rail.appendChild(mMetaEl);
      rail.appendChild(buildDiveButton(margin + railW - 86, row.y + row.h - 38, sw.swarm_id));
      const mCrownEl = buildProgressCrown(margin + 14, row.y + row.h - 14, railW - 110, 5, sw, `${uid}-mcrown-${idx}`);
      rail.appendChild(mCrownEl);
      metroRefs.push({
        swarmId: sw.swarm_id,
        color: sw.element.colors[0],
        laneEl: lane,
        bgEl: laneBg,
        railEl: rail,
        titleEl: mTitleEl,
        metaEl: mMetaEl,
        crownEl: mCrownEl,
        pillRefs,
      });
      lane.appendChild(rail);

      for (let ci = 0; ci < waveList.length; ci += 1) {
        const fullList = row.byWave.get(waveList[ci]) || [];
        if (!fullList.length) continue;
        const overflow = row.capWavePills && fullList.length > METRO_WAVE_PILL_CAP
          ? (fullList.length - METRO_WAVE_PILL_CAP) : 0;
        const visList = overflow ? fullList.slice(0, METRO_WAVE_PILL_CAP) : fullList;
        const totalItems = visList.length + (overflow ? 1 : 0);
        const px = matrixLeft + ci * (colW + colGap) + 6;
        const totalStackH = totalItems * pillH + Math.max(0, totalItems - 1) * pillGap;
        const startPillY = row.y + Math.max(lanePadY, (row.h - totalStackH) / 2);
        visList.forEach((node, nIdx) => {
          const py = startPillY + nIdx * (pillH + pillGap);
          const st = resolveStatusStyle(node.status);
          const pill = svgNode('g', { class: 'ws-metro-pill', 'data-ws-task': node.name });
          const pillBgEl = svgNode('rect', {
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
          });
          pill.appendChild(pillBgEl);
          const pillDotEl = svgNode('circle', {
            cx: px + 14,
            cy: py + pillH / 2,
            r: 4.5,
            fill: st.color,
          });
          pill.appendChild(pillDotEl);
          const pillTitleEl = svgNode('text', {
            x: px + 26,
            y: py + 21,
            class: 'ws-task-title',
            'font-size': 12,
            'font-weight': 600,
          }, trimText(node.label || node.name, 19));
          pill.appendChild(pillTitleEl);
          pillRefs.set(node.name, { bgEl: pillBgEl, dotEl: pillDotEl, titleEl: pillTitleEl });
          lane.appendChild(pill);
        });
        if (overflow > 0) {
          const py = startPillY + visList.length * (pillH + pillGap);
          const morePill = svgNode('g', { class: 'ws-metro-pill is-summary' });
          morePill.appendChild(svgNode('rect', {
            x: px,
            y: py,
            width: colW - 12,
            height: pillH,
            rx: 9,
            fill: 'rgba(148, 163, 184, 0.12)',
            stroke: 'rgba(148, 163, 184, 0.35)',
            'stroke-width': 1.1,
          }));
          morePill.appendChild(svgNode('text', {
            x: px + (colW - 12) / 2,
            y: py + 21,
            'text-anchor': 'middle',
            class: 'ws-svg-muted',
            'font-size': 12,
          }, `+${overflow} more tasks`));
          lane.appendChild(morePill);
        }
      }
      if (hasWaveOverflow && row.laneOverflow > 0) {
        const px = matrixLeft + waveList.length * (colW + colGap) + 6;
        const py = row.y + (row.h - pillH) / 2;
        const ovPill = svgNode('g', { class: 'ws-metro-pill is-summary', 'data-ws-lane-overflow': String(row.laneOverflow) });
        ovPill.appendChild(svgNode('rect', {
          x: px, y: py, width: colW - 12, height: pillH, rx: 9,
          fill: 'rgba(148, 163, 184, 0.12)', stroke: 'rgba(148, 163, 184, 0.35)', 'stroke-width': 1.1,
        }));
        ovPill.appendChild(svgNode('text', {
          x: px + (colW - 12) / 2, y: py + 21, 'text-anchor': 'middle', class: 'ws-svg-muted', 'font-size': 12,
        }, `+${row.laneOverflow} more`));
        lane.appendChild(ovPill);
      }
      lanesLayer.appendChild(lane);
    });

    let dockY = (swarms.length ? bodyBottom : (margin + headerH)) + 20;
    const dockW = Math.max(540, laneTotalW);
    dockY += appendSwarmOverflowBanner(lanesLayer, margin, dockY, dockW, hiddenSwarms);
    const dock = buildPeerDock(model, margin, dockY, dockW, anchors, uid);

    const linksLayer = svgNode('g', { class: 'ws-links-layer' });
    let rightBowMax = 0;
    let jumpIdx = 0;
    const linkArcs = [];
    model.links.forEach((lnk, idx) => {
      if (linkArcs.length >= WS_SVG_LINK_CAP) return;
      const src = anchors.get(lnk.from);
      const dst = anchors.get(lnk.to);
      if (!src || !dst || lnk.from === lnk.to) return;
      const arcEl = buildCrossLinkArc(lnk, idx, src, dst, focus, 'metro', jumpIdx, markerIds);
      linkArcs.push({ idx, el: arcEl });
      linksLayer.appendChild(arcEl);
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
    return {
      width: contentW,
      height: Math.max(contentH, 240),
      portalRefs: null,
      metroRefs,
      linkArcs,
    };
  }

  function getCachedRect(mount) {
    const el = mount?.el;
    if (!el || typeof el.getBoundingClientRect !== 'function') {
      return { left: 0, top: 0, width: 960, height: 560 };
    }
    if (!mount.cachedRect) {
      const r = el.getBoundingClientRect();
      if (r && r.width > 40 && r.height > 40) {
        mount.cachedRect = r;
      } else {
        return { left: safeNum(r?.left, 0), top: safeNum(r?.top, 0), width: 960, height: 560 };
      }
    }
    return mount.cachedRect;
  }

  function scheduleTransformApply(mount) {
    if (!mount || mount.transformRaf) return;
    if (typeof root.requestAnimationFrame !== 'function') {
      applyWorldTransform(mount);
      return;
    }
    mount.transformRaf = root.requestAnimationFrame(() => {
      mount.transformRaf = 0;
      applyWorldTransform(mount);
    });
  }

  function buildWorkspaceCanvasScene(model, layout, viewportW, waveOffset = 0) {
    const swarms = model.swarms;
    const nodes = [];
    const pos = new Map();
    const hitToSwarm = new Map();
    const margin = 28;
    let width = 760;
    let height = 240;
    if (layout === 'metro') {
      const waveInfo = computeMetroWaves(swarms, waveOffset);
      const waveList = waveInfo.cols;
      const railW = 240;
      const colW = 148;
      const colGap = 14;
      const laneH = 74;
      const rowGap = 14;
      const cols = waveList.length + (waveInfo.hiddenTotal > 0 ? 1 : 0);
      const laneW = railW + 16 + Math.max(colW, cols * colW + Math.max(0, cols - 1) * colGap);
      let y = margin + 40;
      for (const sw of swarms) {
        const key = sw.swarm_id;
        nodes.push({
          key,
          title: sw.title,
          subtitle: `${formatPct(sw.effective_pct)} · ${sw.done_tasks}/${sw.total_tasks} · ${formatTok(sw.total_tokens)}`,
          bucket: sw.status,
          color: sw.element?.colors?.[0] || '',
          progress: sw.effective_pct,
        });
        pos.set(key, { x: margin, y, w: laneW, h: laneH });
        hitToSwarm.set(key, key);
        const byWave = new Map();
        for (const n of sw.nodes) {
          if (!waveInfo.colIndexByWave.has(n.wave)) continue;
          byWave.set(n.wave, (byWave.get(n.wave) || 0) + 1);
        }
        waveList.forEach((w, ci) => {
          const cnt = byWave.get(w) || 0;
          if (!cnt) return;
          const pk = `w:${key}:${w}`;
          nodes.push({ key: pk, title: `W${w} · ${cnt}`, subtitle: '', bucket: sw.status, color: sw.element?.colors?.[0] || '' });
          pos.set(pk, { x: margin + railW + 12 + ci * (colW + colGap), y: y + 18, w: colW - 8, h: 36 });
          hitToSwarm.set(pk, key);
        });
        y += laneH + rowGap;
      }
      width = margin * 2 + laneW + 40;
      height = Math.max(240, y + margin);
    } else {
      const cols = viewportW >= 1200 ? 3 : (viewportW >= 780 ? 2 : 1);
      const cardW = 320;
      const cardH = 104;
      const gapX = 36;
      const gapY = 28;
      swarms.forEach((sw, idx) => {
        const x = margin + (idx % cols) * (cardW + gapX);
        const y = margin + Math.floor(idx / cols) * (cardH + gapY);
        nodes.push({
          key: sw.swarm_id,
          title: sw.title,
          subtitle: `${formatPct(sw.effective_pct)} · ${sw.done_tasks}/${sw.total_tasks} tasks · ${sw.active_agents}/${sw.total_agents} ag`,
          bucket: sw.status,
          color: sw.element?.colors?.[0] || '',
          progress: sw.effective_pct,
        });
        pos.set(sw.swarm_id, { x, y, w: cardW, h: cardH });
        hitToSwarm.set(sw.swarm_id, sw.swarm_id);
      });
      const rows = Math.max(1, Math.ceil(swarms.length / cols));
      width = margin * 2 + cols * cardW + Math.max(0, cols - 1) * gapX;
      height = margin * 2 + rows * cardH + Math.max(0, rows - 1) * gapY;
    }
    const edges = [];
    for (const lnk of model.links) {
      if (pos.has(lnk.from) && pos.has(lnk.to) && lnk.from !== lnk.to) {
        edges.push({ from: lnk.from, to: lnk.to, kind: lnk.kind });
      }
    }
    return {
      scene: {
        kind: 'workspace', width, height, nodes, edges, pos,
        orientation: layout === 'metro' ? 'TD' : 'LR',
        theme: root.document?.documentElement?.getAttribute?.('data-theme') === 'light' ? 'light' : 'dark',
        livingGridOn: N.livingGrid?.getTheme?.() !== 'off',
      },
      width,
      height,
      hitToSwarm,
    };
  }

  function computeTopoSig(model, layout, rectW, waveOffset = 0, useCanvas = false, focusId = '') {
    const F = '\x1f';
    const R = '\x1e';
    const swarmParts = model.swarms.map((sw) => {
      const nodeSig = (sw.nodes || []).map((n) => [
        n.name, n.wave, (n.depends_on || []).join(','),
      ].join(F)).join(';');
      const edgeSig = (sw.edges || []).map((e) => `${e.from}>${e.to}`).join(';');
      return [
        sw.swarm_id, sw.parent_swarm_id, sw.branch, sw.isolated_worktree ? 1 : 0,
        sw.element_key, sw.element?.id || '', nodeSig, edgeSig,
      ].join(F);
    }).join(R);
    const lnkTopo = model.links.map((l) => `${l.from}>${l.to}:${l.kind}`).join(';');
    if (useCanvas) {
      return [
        layout, Math.round(rectW), waveOffset, 1, model.wsKey, model.repoName, model.branch, swarmParts, lnkTopo,
      ].join('||');
    }
    const winFocus = model.swarms.length > WS_SVG_SWARM_WINDOW ? focusId : '';
    const soloSig = model.solos.map((s) => [
      s.session_id, s.conv_id, s.label, s.branch, s.goal, (s.claimed_paths || []).join(','),
    ].join(F)).join(R);
    const remSig = model.remotes.map((r) => [
      r.session_id, r.full_session_id, r.peer_prefix, r.host_label, r.title, r.branch, r.kind,
    ].join(F)).join(R);
    const ovSig = model.overlaps.map((o) => [
      o.path, o.seq, (o.owners || []).join(','), o.body,
    ].join(F)).join(R);
    const lnkSig = model.links.map((l) => [
      `${l.from}>${l.to}`, l.kind, l.intent, l.label, (l.paths || []).join(','), l.seq, l.body,
    ].join(F)).join(R);
    return [
      layout, Math.round(rectW), waveOffset, 0, winFocus, model.wsKey, model.repoName, model.branch,
      swarmParts, soloSig, remSig, ovSig, lnkSig,
    ].join('||');
  }

  function computeSceneSig(model, layout, rectW, waveOffset = 0, useCanvas = false) {
    const F = '\x1f';
    const R = '\x1e';
    const swarmParts = model.swarms.map((sw) => {
      const nodeSig = (sw.nodes || []).map((n) => [
        n.name, n.label, n.status, n.assignee, n.host, n.wave,
        (n.depends_on || []).join(','), n.generation, (n.owned_paths || []).join(','),
      ].join(F)).join(';');
      const edgeSig = (sw.edges || []).map((e) => `${e.from}>${e.to}`).join(';');
      return [
        sw.swarm_id, sw.parent_swarm_id, sw.title, sw.goal, sw.status, sw.branch,
        sw.isolated_worktree ? 1 : 0, sw.active_agents, sw.total_agents,
        sw.effective_pct, sw.done_tasks, sw.total_tasks, sw.total_tokens,
        sw.dominant_model, sw.element_key, sw.element?.id || '', nodeSig, edgeSig,
      ].join(F);
    }).join(R);
    const soloSig = model.solos.map((s) => [
      s.session_id, s.conv_id, s.label, s.branch, s.goal, (s.claimed_paths || []).join(','),
    ].join(F)).join(R);
    const remSig = model.remotes.map((r) => [
      r.session_id, r.full_session_id, r.peer_prefix, r.host_label, r.title, r.branch, r.kind,
    ].join(F)).join(R);
    const ovSig = model.overlaps.map((o) => [
      o.path, o.seq, (o.owners || []).join(','), o.body,
    ].join(F)).join(R);
    const lnkSig = model.links.map((l) => [
      `${l.from}>${l.to}`, l.kind, l.intent, l.label, (l.paths || []).join(','), l.seq, l.body,
    ].join(F)).join(R);
    return [
      layout, Math.round(rectW), waveOffset, useCanvas ? 1 : 0, model.wsKey, model.repoName, model.branch, model.headSha,
      model.dirtyUnmerged ? 1 : 0, swarmParts, soloSig, remSig, ovSig, lnkSig,
    ].join('||');
  }

  function patchFocusInPlace(mount, focus) {
    if (!mount) return;
    const refs = mount.focusRefs;
    if (refs?.portalRefs) {
      for (let i = 0; i < refs.portalRefs.length; i += 1) {
        const ref = refs.portalRefs[i];
        const isFocused = focus.focusId === ref.swarmId;
        const isDimmed = focus.hasFocus && !focus.activeSwarms.has(ref.swarmId);
        ref.portalEl.classList?.toggle('is-focused', isFocused);
        ref.portalEl.classList?.toggle('is-dimmed', isDimmed);
        ref.glassEl.setAttribute('stroke', isFocused ? ref.color : 'rgba(148, 163, 184, 0.28)');
        ref.glassEl.setAttribute('stroke-width', String(isFocused ? 2 : 1.2));
      }
    }
    if (refs?.metroRefs) {
      for (let i = 0; i < refs.metroRefs.length; i += 1) {
        const ref = refs.metroRefs[i];
        const isFocused = focus.focusId === ref.swarmId;
        const isDimmed = focus.hasFocus && !focus.activeSwarms.has(ref.swarmId);
        ref.laneEl.classList?.toggle('is-focused', isFocused);
        ref.laneEl.classList?.toggle('is-dimmed', isDimmed);
        ref.bgEl.setAttribute('stroke', isFocused ? ref.color : 'rgba(148, 163, 184, 0.22)');
        ref.bgEl.setAttribute('stroke-width', String(isFocused ? 2 : 1.1));
        ref.railEl.classList?.toggle('is-focused', isFocused);
      }
    }
    if (refs?.linkArcs) {
      for (let i = 0; i < refs.linkArcs.length; i += 1) {
        const entry = refs.linkArcs[i];
        const dimmed = focus.hasFocus && !focus.activeLinks.has(entry.idx);
        const active = focus.hasFocus && focus.activeLinks.has(entry.idx);
        entry.el.classList?.toggle('is-focused', active);
        entry.el.classList?.toggle('is-dimmed', dimmed);
        const lr = entry.el._wsLinkRefs;
        if (lr) {
          lr.haloEl?.setAttribute('stroke-opacity', String(dimmed ? 0.12 : 0.22));
          lr.haloEl?.setAttribute('stroke-width', String(active ? 7 : 5));
          lr.flowEl?.setAttribute('stroke-opacity', String(dimmed ? 0.28 : 0.92));
          lr.flowEl?.setAttribute('stroke-width', String(active ? 2.6 : 2));
          lr.pillBgEl?.setAttribute('stroke-opacity', String(dimmed ? 0.28 : 0.78));
        }
      }
    }
    if (focus.hasFocus) {
      const focusedSwarm = mount.model?.swarms?.find((s) => s.swarm_id === focus.focusId);
      const label = `Focus: ${trimText(focusedSwarm?.title || focus.focusId, 20)} ×`;
      if (!mount.focusClearBtn && mount.hudStatsEl) {
        const clearBtn = htmlNode('button', {
          type: 'button',
          class: 'ws-graph-hud-btn is-focus',
          'data-ws-hud-action': 'clear-focus',
        }, label);
        mount.hudStatsEl.appendChild(clearBtn);
        mount.focusClearBtn = clearBtn;
      } else if (mount.focusClearBtn) {
        mount.focusClearBtn.textContent = label;
      }
    } else if (mount.focusClearBtn) {
      if (mount.focusClearBtn.parentNode && typeof mount.focusClearBtn.parentNode.removeChild === 'function') {
        mount.focusClearBtn.parentNode.removeChild(mount.focusClearBtn);
      } else {
        mount.focusClearBtn.remove?.();
      }
      mount.focusClearBtn = null;
    }
    if (mount.canvasScene?.isSupported) applyWorldTransform(mount);
  }

  function applyWorldTransform(mount) {
    if (!mount || (!mount.worldEl && !mount.canvasScene?.isSupported)) return;
    const { tx, ty, scale } = mount.view;
    const clampedScale = clamp(scale, 0.25, 2.8);
    if (mount.worldEl) {
      mount.worldEl.setAttribute('transform', `translate(${safeNum(tx, 0).toFixed(2)}, ${safeNum(ty, 0).toFixed(2)}) scale(${clampedScale.toFixed(4)})`);
    }
    if (mount.canvasScene?.isSupported) {
      const rect = getCachedRect(mount);
      mount.canvasScene.render({
        tx: safeNum(tx, 0),
        ty: safeNum(ty, 0),
        k: clampedScale,
        width: rect.width,
        height: rect.height,
        selectedKey: mount.focusId,
        theme: root.document?.documentElement?.getAttribute?.('data-theme') === 'light' ? 'light' : 'dark',
        livingGridOn: N.livingGrid?.getTheme?.() !== 'off',
      });
    }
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
    mount.cachedRect = null;
    const el = mount.el;
    if (el && typeof el.getBoundingClientRect === 'function') {
      const raw = el.getBoundingClientRect();
      if (!raw || safeNum(raw.width, 0) <= 40 || safeNum(raw.height, 0) <= 40) return;
    }
    const rect = getCachedRect(mount);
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
    scheduleTransformApply(mount);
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
    if (mount.model && (mount.svgEl || mount.canvasScene?.isSupported || mount.isEmpty)) {
      const nextState = computeFocusState(mount.model, clean);
      mount.focusId = nextState.focusId;
      mount.appliedFocusId = nextState.focusId;
      patchFocusInPlace(mount, nextState);
      return;
    }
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
      mount.cachedRect = typeof el.getBoundingClientRect === 'function' ? el.getBoundingClientRect() : null;
      mount.view.dragging = true;
      mount.view.moved = false;
      mount.view.startX = safeNum(ev.clientX, 0);
      mount.view.startY = safeNum(ev.clientY, 0);
      mount.view.startTx = mount.view.tx;
      mount.view.startTy = mount.view.ty;
      el.classList?.add('is-panning');
      el.setAttribute?.('data-interacting', '1');
    };

    const onPointerMove = (ev) => {
      if (!mount.view.dragging) return;
      const dx = safeNum(ev.clientX, 0) - mount.view.startX;
      const dy = safeNum(ev.clientY, 0) - mount.view.startY;
      if (Math.abs(dx) > 4 || Math.abs(dy) > 4) mount.view.moved = true;
      mount.view.tx = mount.view.startTx + dx;
      mount.view.ty = mount.view.startTy + dy;
      mount.userAdjusted = true;
      scheduleTransformApply(mount);
    };

    const endDrag = () => {
      if (!mount.view.dragging) return;
      mount.view.dragging = false;
      el.classList?.remove('is-panning');
      if (!mount.wheelInteractingTimer) el.removeAttribute?.('data-interacting');
    };

    const onWheel = (ev) => {
      if (typeof ev.preventDefault === 'function') ev.preventDefault();
      const rect = getCachedRect(mount);
      const cx = safeNum(ev.clientX, rect.width / 2) - safeNum(rect.left, 0);
      const cy = safeNum(ev.clientY, rect.height / 2) - safeNum(rect.top, 0);
      el.setAttribute?.('data-interacting', '1');
      if (mount.wheelInteractingTimer) root.clearTimeout?.(mount.wheelInteractingTimer);
      mount.wheelInteractingTimer = root.setTimeout?.(() => {
        mount.wheelInteractingTimer = 0;
        if (!mount.view.dragging) el.removeAttribute?.('data-interacting');
      }, 160) || 0;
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

      if (mount.canvasScene?.isSupported) {
        const rect = getCachedRect(mount);
        const inv = 1 / Math.max(0.05, mount.view.scale);
        const rawHit = mount.canvasScene.hitTest(
          (safeNum(ev.clientX, 0) - safeNum(rect.left, 0) - mount.view.tx) * inv,
          (safeNum(ev.clientY, 0) - safeNum(rect.top, 0) - mount.view.ty) * inv
        );
        const sid = rawHit ? (mount.canvasHitToSwarm?.get(rawHit) || rawHit) : '';
        if (sid) resolveFocusHandler(mount, mount.focusId === sid ? '' : sid);
        else if (mount.focusId) resolveFocusHandler(mount, '');
        return;
      }

      if (mount.focusId && target?.closest?.('.ws-graph-svg') && !target?.closest?.('.ws-portal-card')) {
        resolveFocusHandler(mount, '');
      }
    };

    const onDblClick = (ev) => {
      const portalEl = ev.target?.closest?.('[data-ws-portal-swarm]');
      let sid = portalEl?.getAttribute('data-ws-portal-swarm') || '';
      if (!sid && mount.canvasScene?.isSupported) {
        const rect = getCachedRect(mount);
        const inv = 1 / Math.max(0.05, mount.view.scale);
        const rawHit = mount.canvasScene.hitTest(
          (safeNum(ev.clientX, 0) - safeNum(rect.left, 0) - mount.view.tx) * inv,
          (safeNum(ev.clientY, 0) - safeNum(rect.top, 0) - mount.view.ty) * inv
        );
        sid = rawHit ? (mount.canvasHitToSwarm?.get(rawHit) || rawHit) : '';
      }
      if (!sid) return;
      if (typeof ev.stopPropagation === 'function') ev.stopPropagation();
      resolveDiveHandler(mount, sid);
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
        mount.cachedRect = null;
        if (!mount.userAdjusted) fitViewToContainer(mount);
      });
      mount.resizeObserver.observe(el);
    }

    mount.cleanupListeners = () => {
      if (mount.transformRaf && typeof root.cancelAnimationFrame === 'function') {
        root.cancelAnimationFrame(mount.transformRaf);
      }
      mount.transformRaf = 0;
      if (mount.wheelInteractingTimer) root.clearTimeout?.(mount.wheelInteractingTimer);
      mount.wheelInteractingTimer = 0;
      el.removeAttribute?.('data-interacting');
    el.removeAttribute?.('data-ws-renderer');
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
    const repoEl = htmlNode('span', { class: 'ws-hud-chip' }, `${model.repoName}${branchSuffix}`);
    stats.appendChild(repoEl);
    const swarmsEl = htmlNode('span', { class: 'ws-hud-chip' }, `${model.swarms.length} swarms · ${model.links.length} links`);
    stats.appendChild(swarmsEl);
    let overlapEl = null;
    if (model.overlaps.length > 0) {
      overlapEl = htmlNode('span', { class: 'ws-hud-chip is-warn' }, `${model.overlaps.length} overlap${model.overlaps.length === 1 ? '' : 's'}`);
      stats.appendChild(overlapEl);
    }
    let dirtyEl = null;
    if (model.dirtyUnmerged) {
      dirtyEl = htmlNode('span', { class: 'ws-hud-chip is-warn' }, 'Dirty unmerged');
      stats.appendChild(dirtyEl);
    }
    const layoutEl = htmlNode('span', { class: 'ws-hud-chip' }, layout === 'metro' ? 'Metro' : 'Portals');
    stats.appendChild(layoutEl);

    if (focus.hasFocus) {
      const focusedSwarm = model.swarms.find((s) => s.swarm_id === focus.focusId);
      const clearBtn = htmlNode('button', {
        type: 'button',
        class: 'ws-graph-hud-btn is-focus',
        'data-ws-hud-action': 'clear-focus',
      }, `Focus: ${trimText(focusedSwarm?.title || focus.focusId, 20)} ×`);
      stats.appendChild(clearBtn);
      mount.focusClearBtn = clearBtn;
    } else {
      mount.focusClearBtn = null;
    }
    mount.hudStatsEl = stats;
    mount.hudRefs = { stats, repoEl, swarmsEl, overlapEl, dirtyEl, layoutEl };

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

  function patchHudInPlace(mount, model, focus, layout) {
    const h = mount?.hudRefs;
    if (!h) return;
    const branchSuffix = model.branch ? ` @ ${model.branch}` : '';
    const repoTxt = `${model.repoName}${branchSuffix}`;
    if (h.repoEl.textContent !== repoTxt) h.repoEl.textContent = repoTxt;
    const swTxt = `${model.swarms.length} swarms · ${model.links.length} links`;
    if (h.swarmsEl.textContent !== swTxt) h.swarmsEl.textContent = swTxt;
    const layTxt = layout === 'metro' ? 'Metro' : 'Portals';
    if (h.layoutEl.textContent !== layTxt) h.layoutEl.textContent = layTxt;

    if (model.overlaps.length > 0) {
      const ovTxt = `${model.overlaps.length} overlap${model.overlaps.length === 1 ? '' : 's'}`;
      if (!h.overlapEl) {
        h.overlapEl = htmlNode('span', { class: 'ws-hud-chip is-warn' }, ovTxt);
        h.stats.insertBefore(h.overlapEl, h.dirtyEl || h.layoutEl);
      } else if (h.overlapEl.textContent !== ovTxt) {
        h.overlapEl.textContent = ovTxt;
      }
    } else if (h.overlapEl) {
      h.overlapEl.remove?.() || h.stats.removeChild?.(h.overlapEl);
      h.overlapEl = null;
    }

    if (model.dirtyUnmerged) {
      if (!h.dirtyEl) {
        h.dirtyEl = htmlNode('span', { class: 'ws-hud-chip is-warn' }, 'Dirty unmerged');
        h.stats.insertBefore(h.dirtyEl, h.layoutEl);
      }
    } else if (h.dirtyEl) {
      h.dirtyEl.remove?.() || h.stats.removeChild?.(h.dirtyEl);
      h.dirtyEl = null;
    }
  }

  function patchWorkspaceSvgInPlace(mount, model) {
    const refs = mount?.focusRefs;
    if (!refs) return;
    const swById = new Map();
    for (const sw of model.swarms) swById.set(sw.swarm_id, sw);
    if (refs.portalRefs) {
      for (const r of refs.portalRefs) {
        const sw = swById.get(r.swarmId);
        if (!sw) continue;
        const nextTitle = trimText(sw.title, r.titleLimit);
        if (r.titleEl.textContent !== nextTitle) r.titleEl.textContent = nextTitle;
        const metaParts = [
          formatPct(sw.effective_pct),
          `${sw.done_tasks}/${sw.total_tasks} tasks`,
          `${sw.active_agents}/${sw.total_agents} ag`,
          formatTok(sw.total_tokens),
        ];
        if (sw.branch) metaParts.push(trimText(sw.branch, 18));
        const nextMeta = trimText(metaParts.join(' · '), r.metaLimit);
        if (r.metaEl.textContent !== nextMeta) r.metaEl.textContent = nextMeta;
        updateProgressCrown(r.crownEl, sw);
        updateNestedMiniDag(r.miniGroupEl, sw);
      }
    }
    if (refs.metroRefs) {
      for (const r of refs.metroRefs) {
        const sw = swById.get(r.swarmId);
        if (!sw) continue;
        const nextTitle = trimText(sw.title, 22);
        if (r.titleEl.textContent !== nextTitle) r.titleEl.textContent = nextTitle;
        const nextMeta = trimText(`${formatPct(sw.effective_pct)} · ${sw.done_tasks}/${sw.total_tasks} · ${formatTok(sw.total_tokens)}`, 27);
        if (r.metaEl.textContent !== nextMeta) r.metaEl.textContent = nextMeta;
        updateProgressCrown(r.crownEl, sw);
        if (r.pillRefs) {
          for (const node of (sw.nodes || [])) {
            const pr = r.pillRefs.get(node.name);
            if (!pr) continue;
            const st = resolveStatusStyle(node.status);
            pr.bgEl.setAttribute('stroke', st.color);
            pr.dotEl.setAttribute('fill', st.color);
            const nt = trimText(node.label || node.name, 19);
            if (pr.titleEl.textContent !== nt) pr.titleEl.textContent = nt;
          }
        }
      }
    }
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

    mount.cachedRect = null;
    const rectW = Math.max(60, safeNum(getCachedRect(mount).width, 960));
    const isEmpty = model.swarms.length === 0 && model.solos.length === 0 && model.remotes.length === 0 && model.overlaps.length === 0;
    const waveOffset = Math.max(0, Math.floor(safeNum(parsed.opts.waveOffset, 0)));
    const totalNodes = model.swarms.reduce((s, sw) => s + (sw.nodes?.length || 0), 0);
    const wantCanvas = !isEmpty && parsed.opts.preferCanvas !== false && (totalNodes > 24 || model.swarms.length > 12);
    const sceneSig = computeSceneSig(model, layout, rectW, waveOffset, wantCanvas);
    const topoSig = isEmpty ? '' : computeTopoSig(model, layout, rectW, waveOffset, wantCanvas, focus.focusId);

    if (mount.sceneSig === sceneSig && ((isEmpty && mount.isEmpty) || (!isEmpty && (mount.svgEl || mount.canvasScene?.isSupported)))) {
      if (mount.appliedFocusId !== focus.focusId) {
        mount.appliedFocusId = focus.focusId;
        patchFocusInPlace(mount, focus);
      }
      bindViewportInteractions(mount);
      if (!isEmpty) {
        if (parsed.opts.preserveView || mount.userAdjusted) applyWorldTransform(mount);
        else fitViewToContainer(mount);
      }
      return mount;
    }

    if (!isEmpty && mount.topoSig && mount.topoSig === topoSig) {
      if (wantCanvas && mount.canvasScene?.isSupported) {
        const built = buildWorkspaceCanvasScene(model, layout, rectW, waveOffset);
        built.scene.selectedKey = focus.focusId;
        if (typeof mount.canvasScene.updateVisuals === 'function') {
          mount.canvasScene.updateVisuals(built.scene);
        } else {
          mount.canvasScene.setScene(built.scene);
        }
        mount.canvasHitToSwarm = built.hitToSwarm;
        mount.sceneSig = sceneSig;
        mount.appliedFocusId = focus.focusId;
        patchHudInPlace(mount, model, focus, layout);
        bindViewportInteractions(mount);
        if (parsed.opts.preserveView || mount.userAdjusted) applyWorldTransform(mount);
        else fitViewToContainer(mount);
        return mount;
      }
      if (!wantCanvas && mount.svgEl && mount.focusRefs) {
        patchWorkspaceSvgInPlace(mount, model);
        mount.appliedFocusId = focus.focusId;
        patchFocusInPlace(mount, focus);
        patchHudInPlace(mount, model, focus, layout);
        mount.sceneSig = sceneSig;
        bindViewportInteractions(mount);
        if (parsed.opts.preserveView || mount.userAdjusted) applyWorldTransform(mount);
        else fitViewToContainer(mount);
        return mount;
      }
    }

    if (mount.canvasScene) {
      mount.canvasScene.destroy();
      mount.canvasScene = null;
    }
    mount.canvasHitToSwarm = null;
    mount.hudRefs = null;
    clearChildren(el);
    mount.sceneSig = sceneSig;
    mount.topoSig = topoSig;
    mount.appliedFocusId = focus.focusId;
    mount.isEmpty = isEmpty;

    if (isEmpty) {
      el.removeAttribute?.('data-ws-renderer');
      renderEmptyScene(el, model);
      mount.svgEl = null;
      mount.worldEl = null;
      mount.focusRefs = null;
      el.appendChild(buildHud(mount, model, focus, layout));
      bindViewportInteractions(mount);
      return mount;
    }

    if (wantCanvas && typeof N._graphInternals?.createCanvasGraphScene === 'function') {
      const cs = N._graphInternals.createCanvasGraphScene({ container: el, className: 'dag-canvas-layer', maxDpr: 1.5 });
      if (cs?.isSupported) {
        const built = buildWorkspaceCanvasScene(model, layout, rectW, waveOffset);
        built.scene.selectedKey = focus.focusId;
        cs.setScene(built.scene);
        mount.canvasScene = cs;
        mount.canvasHitToSwarm = built.hitToSwarm;
        mount.view.contentW = built.width;
        mount.view.contentH = built.height;
        mount.svgEl = null;
        mount.worldEl = null;
        mount.focusRefs = null;
        el.setAttribute?.('data-ws-renderer', 'canvas');
        el.appendChild(buildHud(mount, model, focus, layout));
        bindViewportInteractions(mount);
        if (parsed.opts.preserveView || mount.userAdjusted) applyWorldTransform(mount);
        else fitViewToContainer(mount);
        return mount;
      }
      cs?.destroy?.();
    }

    el.setAttribute?.('data-ws-renderer', 'svg');
    const svgAttrs = {
      class: 'ws-graph-svg',
      width: '100%',
      height: '100%',
      'data-ws-layout': layout,
      role: 'img',
      'aria-label': `Workspace graph for ${model.repoName} in ${layout} layout`,
    };
    if (model.links.length > WS_MANY_EDGES_THRESHOLD) {
      svgAttrs['data-many-edges'] = '1';
    }
    const svg = svgNode('svg', svgAttrs);
    const markerIds = appendArrowMarkers(svg, mount.uid);
    const world = svgNode('g', { class: 'ws-graph-world' });

    const dims = layout === 'metro'
      ? buildMetroScene(world, model, focus, rectW, mount.uid, markerIds, waveOffset)
      : buildPortalsScene(world, model, focus, rectW, mount.uid, markerIds);

    mount.view.contentW = dims.width;
    mount.view.contentH = dims.height;
    mount.svgEl = svg;
    mount.worldEl = world;
    mount.focusRefs = {
      portalRefs: dims.portalRefs || null,
      metroRefs: dims.metroRefs || null,
      linkArcs: dims.linkArcs || [],
    };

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
      mount.canvasScene?.destroy?.();
      mount.canvasScene = null;
      mount.canvasHitToSwarm = null;
      mount.svgEl = null;
      mount.worldEl = null;
      mount.zoomLabelEl = null;
      mount.model = null;
      mount.rawData = null;
      mount.opts = null;
      mount.focusRefs = null;
      mount.hudStatsEl = null;
      mount.hudRefs = null;
      mount.focusClearBtn = null;
      mount.cachedRect = null;
      mount.sceneSig = '';
      mount.topoSig = '';
      mount.appliedFocusId = '';
      mount.isEmpty = false;
      mountMap.delete(el);
    }
    if (lastContainer === el) lastContainer = null;
    clearChildren(el);
    el.classList?.remove('is-panning');
    el.removeAttribute?.('data-interacting');
    el.removeAttribute?.('data-ws-renderer');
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

  delete N._wsGraphInternals;
})(typeof window !== 'undefined' ? window : globalThis);
