(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { trim, sentenceCase, formatStatusLabel } = N.fmt;
  const G = N._graphInternals;
  const {
    addSvg, clearEl, glyphIdForNode, gyroPrune, gyroSchedule, isGhostBucket,
    normalizeGraphBgTexture, populateGlyphHost, populateModelBadge, setAttrs, showEl, tx,
    getGraphBgTexture, getLivingAsciiAtlas, setGraphBgTexture,
    createLivingAsciiGrid,
    clampNum, clusterGraph, computeLayout, computeTaskRecoveryLineage, edgeGeometry,
    extractTaskDeps, getDockProgressStyle, humanizeTaskTitle, optionCScaleMetrics, readUIScalePref,
    GHOST_RING_RET_PATH, GHOST_RING_X_PATH, NODE_STATUS_COLORS, cleanFullHostLabel,
    computeWitnessSummary, createDockElement, createEdgeElement, createNodeElement,
    denseCardMetrics, dockContentSig, ensureGraphHoverStyles, nodeCrownSegments,
    parseClusterCardDisplay, populateMetaLine, populateWitnessBadge, populateWitnessPips,
    renderNodeCrownBar, resolveNodeElementHex, updateEdgeGeometry, updateNodeGeometry,
  } = G;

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
      id: markerId, viewBox: '0 0 8 8', refX: 7, refY: 4, markerWidth: 9, markerHeight: 9, orient: 'auto', markerUnits: 'userSpaceOnUse',
    });
    addSvg(marker, 'path', { d: 'M 0.5 1 L 7.2 4 L 0.5 7 z', fill: 'var(--ink-fg, #e6edf3)' });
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
      // Controls can wrap when the workspace selector or issue action appears.
      const controls = viewport.parentElement?.querySelector?.('.graph-float-bar');
      if (controls && viewport.style) {
        const height = controls.getBoundingClientRect().bottom - viewport.getBoundingClientRect().top;
        const inset = Math.max(0, Math.ceil(height + 6)) + 'px';
        if (viewport.style.paddingTop !== inset) viewport.style.paddingTop = inset;
      }
      let padTop = 52;
      try {
        const pt = typeof root.getComputedStyle === 'function' ? parseFloat(root.getComputedStyle(viewport).paddingTop) : NaN;
        if (Number.isFinite(pt) && pt >= 0) padTop = Math.ceil(pt);
      } catch (_) {}
      const topGuard = padTop + 4;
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
    const pickOrientation = (width) => width < 452 ? 'TD' : manualOrientation || N.ui?.getGraphOrientation?.() || N.store?.getState?.()?.prefs?.graphOrientation || 'TD';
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
          ? `${node.title}, ${node.subtitle}. Press Enter to expand group.`
          : [node.title, node.subtitle, node.modelBadge?.fullLabel || node.modelTag].filter(Boolean).join(', '));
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
        const subStart = refs.isDense && !isGhost ? ghostTextStart + 16 : ghostTextStart;
        refs.subEl?.setAttribute('x', String(subStart));
        if (refs.isDense && refs.glyphHost) {
          refs.glyphHost.setAttribute('transform', tx(ghostTextStart, dm.subY - 10));
          showEl(refs.glyphHost, !isGhost);
        }
        const resolvedBadge = node.modelBadge || (node.modelTag ? N.fmt?.resolveModelBadge?.(node.modelTag, N.state?.models) : null);
        const witSummary = computeWitnessSummary(node.witnessPips, effectiveBucket, rawStatus);
        if (refs.isDense) {
          const stHex = NODE_STATUS_COLORS[effectiveBucket] || '#64748b';
          const elHex = isGhost ? stHex : resolveNodeElementHex(resolvedBadge, stHex);
          const gradSig = `${stHex}|${elHex}|${isGhost ? 1 : 0}`;
          if (refs.gradSig !== gradSig) {
            refs.gradSig = gradSig;
            refs.leftStop0?.setAttribute('stop-color', stHex);
            refs.leftStop1?.setAttribute('stop-color', stHex);
            refs.mistStop0?.setAttribute('stop-color', elHex);
            refs.mistStop0?.setAttribute('stop-opacity', isGhost || effectiveBucket === 'pending' ? '0' : '0.24');
            refs.topStop0?.setAttribute('stop-color', stHex);
            refs.topStop0?.setAttribute('stop-opacity', isGhost || effectiveBucket === 'pending' ? '0' : '0.12');
          }
          if (refs.crownEl) {
            const skin = getDockProgressStyle();
            const cSegs = nodeCrownSegments(node, effectiveBucket, witSummary);
            const cSig = `${skin}|${cSegs.join(',')}|${stHex}|${refs.boxW}`;
            if (refs.crownSig !== cSig) {
              refs.crownSig = cSig;
              const ch = renderNodeCrownBar(refs.crownEl, cSegs, refs.boxW, stHex, skin, refs.idSeed);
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
          // Reserve review and retry badges first. Constrain both lines of
          // telemetry to the available space on a narrow or crowded card.
          const cols = Math.max(0, Math.floor((footRightX - dm.padX) / (dm.metaFont * .65)));
          const duration = node.durationLabel || (effectiveBucket === 'pending' ? 'queued' : '');
          const durStr = duration.length <= cols ? duration : '';
          if (refs.footerTokEl) {
            const label = node.tokenLabel || (resolvedBadge?.kind === 'pill' ? '' : resolvedBadge?.text || node.modelTag || '');
            const remaining = cols - (durStr ? durStr.length + 2 : 0);
            const text = remaining >= 3 ? trim(label, remaining) : '';
            if (refs.footerTokEl.textContent !== text) refs.footerTokEl.textContent = text;
          }
          if (refs.footerMetaEl) {
            refs.footerMetaEl.setAttribute('x', String(Math.round(footRightX)));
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
          const subAvailPx = refs.boxW - subStart - subRightMargin;
          const nextSub = subAvailPx < 22
            ? ''
            : trim(rawSub, Math.max(isGhost || subRightReserve > 0 ? 3 : 8, Math.floor(subAvailPx / subCharPx)));
          if (refs.titleEl.textContent !== nextTitle) refs.titleEl.textContent = nextTitle;
          if (refs.subEl.textContent !== nextSub) refs.subEl.textContent = nextSub;
          if (!isGhost) {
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
      orientation = model.orientation || pickOrientation(layoutW);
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
    let lastScrollL = viewport.scrollLeft || 0;
    let lastScrollT = viewport.scrollTop || 0;
    let sloshPtr = null;
    viewport.addEventListener('scroll', () => {
      const curL = viewport.scrollLeft || 0;
      const curT = viewport.scrollTop || 0;
      const dL = curL - lastScrollL;
      const dT = curT - lastScrollT;
      lastScrollL = curL;
      lastScrollT = curT;
      livingGrid.syncViewport(vp.k);
      if (!syncingScroll && (dL || dT)) {
        const bw = Math.max(240, containerW || 360);
        const bh = Math.max(240, viewH || 480);
        livingGrid.injectSlosh?.(
          Math.max(-1.8, Math.min(1.8, (-dL / bw) * 6.5)),
          Math.max(-1.8, Math.min(1.8, (-dT / bh) * 6.5))
        );
      }
      if (syncingScroll || drag?.moved) return;
      const scrolled = curL > 2 || curT > 2;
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
      if (e.button !== 0 && e.pointerType !== 'touch') return;
      const r = viewport.getBoundingClientRect();
      if (e.clientX - r.left > viewport.clientWidth || e.clientY - r.top > viewport.clientHeight) return;
      sloshPtr = { id: e.pointerId, lx: e.clientX, ly: e.clientY, isTouch: e.pointerType === 'touch', w: Math.max(240, r.width || 360), h: Math.max(240, r.height || 480) };
      if (sloshPtr.isTouch) return; // Keep backdrop motion while the browser handles touch scrolling.
      if (viewport.scrollWidth <= viewport.clientWidth + 2 && viewport.scrollHeight <= viewport.clientHeight + 2 && Math.abs(vp.k - vp.autoFitK) <= 0.01) return;
      drag = { id: e.pointerId, sx: e.clientX, sy: e.clientY, sl: viewport.scrollLeft, st: viewport.scrollTop, moved: false };
    });
    viewport.addEventListener('pointermove', (e) => {
      livingGrid.onPointerMove(e.clientX, e.clientY);
      if (sloshPtr && e.pointerId === sloshPtr.id) {
        const sdx = e.clientX - sloshPtr.lx;
        const sdy = e.clientY - sloshPtr.ly;
        sloshPtr.lx = e.clientX;
        sloshPtr.ly = e.clientY;
        if (Math.abs(sdx) + Math.abs(sdy) > 1.5) {
          const gain = sloshPtr.isTouch ? 8.5 : 5.2;
          const ix = Math.max(-2.4, Math.min(2.4, (sdx / sloshPtr.w) * gain));
          const iy = Math.max(-2.4, Math.min(2.4, (sdy / sloshPtr.h) * gain));
          livingGrid.injectSlosh?.(ix, iy);
        }
      }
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
      if (sloshPtr && e.pointerId === sloshPtr.id) sloshPtr = null;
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
    svg.addEventListener('pointerover', (e) => {
      if (e.pointerType === 'touch') return;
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
    svg.addEventListener('pointerleave', clearHoverAttrs);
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

  delete N._graphInternals;
})(window);
