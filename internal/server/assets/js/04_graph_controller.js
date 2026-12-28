(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    GYRO_MAX_ACTIVE, addSvg, clearEl, gyroPrune, gyroSchedule, gyroUnregisterSubtree,
    isGhostBucket, isGyroHidden, normalizeGraphBgTexture, populateModelBadge, setAttrs, svgEl, tx, visibilityApi,
    buildSpatialIndex, clampNum, clearDockPages, clusterGraph, computeLayout, computeTaskRecoveryLineage, edgeGeometry,
    extractTaskDeps, getDockProgressStyle, humanizeTaskTitle, optionCScaleMetrics, readUIScalePref, setDockBranchPage,
    createDockElement, createEdgeElement, createNodeElement, createProxyNodeElement,
    denseCardMetrics, dockContentSig, patchDockElement, patchNodeElement,
    updateEdgeGeometry, updateNodeGeometry,
    buildAdjacencyMaps, buildGraphControlsHTML, buildLayerIndex, computeDockLayoutSig,
    createGraphCanvasHost, createGyroOverlayBridge, edgeEndpointSig,
    makeNoopLivingGrid, readInitialBgTheme, walkGraphChain,
  } = G;

  const VIRTUAL_NODE_THRESHOLD = 48;
  const LOD_PROXY_ZOOM = 0.80;
  const LOD_PROXY_VISIBLE_MAX = 64;
  const MANY_EDGES_THRESHOLD = 20;
  const LAYOUT_CACHE_MAX = 2;
  const CRIT_FLUSH_MIN_MS = 500;
  const EMPTY_SET = new Set();
  const nowMs = () => (typeof performance !== 'undefined' && typeof performance.now === 'function' ? performance.now() : Date.now());
  const makeFrag = () => (typeof document !== 'undefined' && typeof document.createDocumentFragment === 'function'
    ? document.createDocumentFragment() : null);
  const removeEl = (el) => {
    if (!el) return;
    if (typeof el.remove === 'function') el.remove();
    else el.parentNode?.removeChild?.(el);
  };
  function createGraphController({
    svg, viewport, emptyEl, controlsEl, legendEl, prefix, preferCanvas,
    onSelect, onOpenChat, onOpenSubSwarm, onToggleSubSwarm, onToggleFoldedDone, onCardHover,
  }) {
    const markerId = `${prefix}-arrow`;
    const expandedClusters = new Set();
    const [nodeEls, dockEls, edgeEls, prevBuckets, echoTimers] = [new Map(), new Map(), new Map(), new Map(), new Map()];
    const layoutCache = new Map();
    let nodeByKey = new Map();
    let edgeByKey = new Map();
    let adjUp = new Map();
    let adjDown = new Map();
    let layerIndexByKey = new Map();
    let spatialIndex = null;
    let rawModel = null;
    let viewModel = { nodes: [], edges: [] };
    let layout = { layers: [], pos: new Map(), contentW: 320, contentH: 156 };
    let currentGraphId = '';
    let topoSig = '';
    let activeLayoutKey = '';
    let orientation = 'TD';
    let manualOrientation = null;
    let selectedKey = null;
    let focusedKey = null;
    let pointedKey = null;
    let hoveredHoverKey = '';
    let hoveredNodeKey = '';
    let lastLinkedCardKey = '';
    let [hoveredNodeEl, hoveredDockEl, hoveredEdgeEl, hoveredEdgeLabelEl] = [null, null, null, null];
    let tipEl = null;
    let tipNodeKey = '';
    let tipBadgeEl = null;
    let tipHostRefs = null;
    let tipHideTimer = null;
    let tipOpenTimer = null;
    let tipOpenTimerKey = '';
    let tipHovered = false;
    let hoverChainKey = '';
    let focusChainKey = '';
    let activeChainResult = null;
    let viewH = 240;
    let containerW = 360;
    let vp = { tx: 0, ty: 0, k: 1, autoFitK: 1, userControlled: false, followActive: false };
    let lastUiScale = '';
    let lastPrefOrientation = '';
    let syncingScroll = false;
    let syncingScrollRaf = 0;
    let coalesceTimer = null;
    let coalesceDueAt = 0;
    let suppressClickTimer = null;
    let wheelInteractingTimer = null;
    let cachedVpRect = null;
    let cachedApplyVpRect = null;
    let cachedApplyRects = null;
    let cachedComputedPadTop = null;
    let rectDirty = true;
    let virtRaf = 0;
    let pendingRaw = null;
    let pendingCrit = false;
    let lastCritFlushAt = -Infinity;
    let legendItems = [];
    let lastLegendSig = null;
    let lastControlsSig = null;
    let lastTransformSig = '';
    let cachedSvgOffL = 0;
    let cachedSvgOffT = 0;
    let cachedPadTop = 52;
    let isVirtualized = false;
    let useProxyLod = false;
    let lastManyEdges = false;
    let hasRunning = false;
    let firstRunningKey = '';
    let mountedEpoch = 0;
    let virtEpoch = 0;
    let lastVirtSig = '';
    let lastHighlightSig = '';
    let lastSvgSelected = '';
    let lastTabindexSig = '';
    let destroyed = false;
    let transientReleased = false;
    let inCommit = false;
    let wheelRaf = 0;
    let pendingWheel = null;
    let useCanvasScene = false;
    let canvasSceneLoaded = false;
    let mountedCanvasKeys = EMPTY_SET;
    let livingGridReal = false;
    let backdropLoading = false;
    let lastBackdropGraph = null;
    const stats = { layoutCacheHits: 0, layoutCacheMisses: 0, commits: 0 };

    svg.innerHTML = '';
    const defs = addSvg(svg, 'defs', {});
    const sharedDefs = { rootDefs: defs, cache: new Map(), prefix };
    const marker = addSvg(defs, 'marker', {
      id: markerId, viewBox: '0 0 8 8', refX: 7, refY: 4, markerWidth: 9, markerHeight: 9, orient: 'auto', markerUnits: 'userSpaceOnUse',
    });
    addSvg(marker, 'path', { d: 'M 0.5 1 L 7.2 4 L 0.5 7 z', fill: 'var(--ink-fg, #e6edf3)' });
    const vpGroup = addSvg(svg, 'g', { class: 'g-viewport' });
    const [edgesLayer, docksLayer, nodesLayer, labelsLayer] = ['g-edges', 'g-docks', 'g-nodes', 'g-edge-labels']
      .map((c) => addSvg(vpGroup, 'g', { class: c }));
    let livingGrid = makeNoopLivingGrid();
    const mountRealLivingGrid = () => {
      if (destroyed || livingGridReal || typeof G.createLivingAsciiGrid !== 'function') return;
      livingGrid = G.createLivingAsciiGrid(viewport, svg, { isPrimary: prefix !== 'example' });
      livingGridReal = true;
      livingGrid.syncViewport(vp.k);
      if (lastBackdropGraph) livingGrid.syncGraph(lastBackdropGraph);
    };
    const ensureLivingGrid = () => {
      if (destroyed || livingGridReal) return livingGrid;
      if (typeof G.createLivingAsciiGrid === 'function') { mountRealLivingGrid(); return livingGrid; }
      if (!backdropLoading && readInitialBgTheme() !== 'off' && typeof N.chunks?.load === 'function') {
        backdropLoading = true;
        Promise.resolve(N.chunks.load('backdrop')).then(() => { backdropLoading = false; mountRealLivingGrid(); }, () => { backdropLoading = false; });
      }
      return livingGrid;
    };
    const syncBackdropGraph = (payload) => { lastBackdropGraph = payload; livingGrid.syncGraph(payload); };
    ensureLivingGrid();

    const overlay = createGyroOverlayBridge({
      prefix, viewport,
      getState: () => ({
        destroyed, containerW, viewH, k: vp.k, offL: cachedSvgOffL, offT: cachedSvgOffT,
        nodeEls, nodeByKey, pos: layout.pos, selectedKey, hoveredNodeKey, tipNodeKey,
      }),
    });
    const canvasHost = createGraphCanvasHost(viewport);
    const isOccluded = () => Boolean(
      G.isPlanDetailOpen?.()
      || visibilityApi?.isHidden?.() || visibilityApi?.isHostOccluded?.() || N.api?.isHostOccluded?.()
      || (typeof document !== 'undefined' && (document.hidden || document.documentElement?.getAttribute?.('data-host-occluded') === '1'))
    );
    const cancelCoalesce = () => {
      if (coalesceTimer) { clearTimeout(coalesceTimer); coalesceTimer = null; }
      coalesceDueAt = 0; pendingRaw = null; pendingCrit = false;
    };
    const renderCanvasScene = (skipKeysArg, deferred = false) => {
      if (!useCanvasScene || destroyed || isOccluded()) return;
      const vpArgs = {
        offsetLeft: cachedSvgOffL, offsetTop: cachedSvgOffT,
        width: containerW || viewport.clientWidth || 0, height: viewH || viewport.clientHeight || 0,
        k: vp.k, selectedKey, hoveredKey: hoveredNodeKey, focusedKey, pointedKey,
        chainNodes: activeChainResult?.activeNodes || null,
        chainEdges: activeChainResult?.activeEdges || null,
        skipKeys: skipKeysArg || mountedCanvasKeys, livingGridOn: livingGrid.getTheme?.() !== 'off',
      };
      if (deferred && typeof canvasHost.requestDraw === 'function') canvasHost.requestDraw(vpArgs);
      else canvasHost.render(vpArgs);
    };
    const clearSharedDefs = () => {
      sharedDefs.cache.clear();
      const kids = defs.children ? Array.from(defs.children) : [];
      for (let i = 0; i < kids.length; i++) {
        if (kids[i] !== marker && String(kids[i].tagName || '').toLowerCase() !== 'marker') removeEl(kids[i]);
      }
    };
    const cancelPendingWheel = () => {
      if (wheelRaf && typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(wheelRaf);
      wheelRaf = 0;
      pendingWheel = null;
    };

    const setScroll = (l, t, skipVirtSchedule = false) => {
      syncingScroll = true;
      viewport.scrollLeft = Math.max(0, Math.round(l));
      viewport.scrollTop = Math.max(0, Math.round(t));
      livingGrid.syncViewport(vp.k);
      if ((isVirtualized || useCanvasScene) && !skipVirtSchedule) scheduleVirtualSync();
      overlay.scheduleTick();
      if (!syncingScrollRaf && typeof root.requestAnimationFrame === 'function') {
        syncingScrollRaf = root.requestAnimationFrame(() => {
          syncingScrollRaf = 0;
          if (!destroyed) syncingScroll = false;
        });
      } else if (typeof root.requestAnimationFrame !== 'function') {
        syncingScroll = false;
      }
    };
    let applyRo = null;
    if (typeof root.ResizeObserver === 'function') {
      try {
        applyRo = new root.ResizeObserver(() => {
          rectDirty = true;
          cachedVpRect = null;
          cachedApplyVpRect = null;
        });
        applyRo.observe(viewport);
        if (controlsEl && controlsEl !== viewport) applyRo.observe(controlsEl);
      } catch (_) {}
    }
    const surfaceSize = () => {
      const h = viewport.parentElement || viewport;
      const r = h.getBoundingClientRect();
      return { w: Math.floor(r.width || h.clientWidth || 0), h: Math.floor(r.height || h.clientHeight || 0) };
    };
    const measureViewport = () => {
      const s = surfaceSize();
      if (s.w > 10 && s.w !== containerW) { containerW = s.w; rectDirty = true; }
      if (s.h > 10 && s.h !== viewH) { viewH = s.h; rectDirty = true; }
    };
    const computeAutoFitK = () => {
      const m = layout.scaleMetrics || optionCScaleMetrics(containerW, viewH);
      const maxAutoK = m.maxAutoK || 1.0;
      if (maxAutoK <= 1.0 || !layout.contentW || !layout.contentH) return 1.0;
      const raw = Math.min((containerW - 64) / layout.contentW, (viewH - 88) / layout.contentH, maxAutoK);
      const k = clampNum(1.0, Number.isFinite(raw) ? raw : 1.0, maxAutoK);
      return Number(k.toFixed(3));
    };
    const minZoom = () => (isVirtualized ? 0.2 : 0.65);
    const syncPannable = () => viewport.classList.toggle(
      'is-pannable',
      Math.ceil(layout.contentW * vp.k) > containerW + 2
        || Math.ceil(layout.contentH * vp.k) > viewH + 2
        || Math.abs(vp.k - vp.autoFitK) > 0.01
    );
    const applyTransform = (force = false) => {
      const svgW = Math.max(1, Math.ceil(layout.contentW * vp.k));
      const svgH = Math.max(1, Math.ceil(layout.contentH * vp.k));
      const kStr = vp.k.toFixed(3);
      const tSig = `${svgW}|${svgH}|${kStr}|${vp.autoFitK.toFixed(3)}|${containerW}|${viewH}`;
      if (!force && tSig === lastTransformSig) return;
      lastTransformSig = tSig;
      vp.tx = vp.ty = 0;
      // Batch DOM reads before writes to avoid forced synchronous reflow.
      const curPadStyle = viewport.style ? viewport.style.paddingTop : '';
      const curMtStyle = svg.style ? svg.style.marginTop : '';
      if (rectDirty || !cachedApplyRects) {
        rectDirty = false;
        const controls = viewport.parentElement?.querySelector?.('.graph-float-bar');
        const vpRect = viewport.getBoundingClientRect();
        const ctrlRect = controls ? controls.getBoundingClientRect() : null;
        const svgRect = svg.getBoundingClientRect();
        const sl = viewport.scrollLeft || 0;
        const st = viewport.scrollTop || 0;
        let nextPadTop = cachedPadTop;
        let hasCtrl = false;
        if (ctrlRect && viewport.style) {
          hasCtrl = true;
          nextPadTop = Math.max(0, Math.ceil(ctrlRect.bottom - vpRect.top + 6));
        } else if (cachedComputedPadTop === null || cachedPadTop === 52) {
          try {
            const pt = typeof root.getComputedStyle === 'function' ? parseFloat(root.getComputedStyle(viewport).paddingTop) : NaN;
            if (Number.isFinite(pt) && pt >= 0) {
              cachedComputedPadTop = Math.ceil(pt);
              nextPadTop = cachedComputedPadTop;
            }
          } catch (_) {}
        } else {
          nextPadTop = cachedComputedPadTop;
        }
        const prevPadTop = Number.isFinite(parseFloat(curPadStyle)) ? parseFloat(curPadStyle) : cachedPadTop;
        const prevMt = Number.isFinite(parseFloat(curMtStyle)) ? parseFloat(curMtStyle) : 0;
        cachedApplyVpRect = vpRect;
        cachedApplyRects = {
          hasCtrl,
          padTop: nextPadTop,
          vpW: viewport.clientWidth || vpRect.width || containerW,
          baseOffT: Math.max(0, Math.round((svgRect.top - vpRect.top) + st - prevMt - (hasCtrl ? prevPadTop : 0))),
          baseOffL: Math.max(0, Math.round((svgRect.left - vpRect.left) + sl)),
        };
      }
      cachedPadTop = cachedApplyRects.padTop;
      const topGuard = cachedPadTop + 4;
      const mt = (viewH > topGuard && svgH < viewH - topGuard) ? Math.max(0, Math.round(0.38 * (viewH - topGuard - svgH))) : 0;
      const mtStr = mt > 0 ? `${mt}px` : '0px';
      const inset = cachedApplyRects.hasCtrl ? `${cachedPadTop}px` : '';
      const vpW = cachedApplyRects.vpW || containerW;
      cachedSvgOffL = svg.classList?.contains?.('dag-svg')
        ? (svgW < vpW ? Math.max(0, Math.round((vpW - svgW) / 2)) : 0)
        : cachedApplyRects.baseOffL;
      cachedSvgOffT = Math.max(0, cachedApplyRects.baseOffT + mt + (cachedApplyRects.hasCtrl ? cachedPadTop : 0));
      setAttrs(svg, { width: svgW, height: svgH, viewBox: `0 0 ${svgW} ${svgH}` });
      vpGroup.setAttribute('transform', `scale(${kStr})`);
      if (inset && viewport.style && curPadStyle !== inset) viewport.style.paddingTop = inset;
      if (svg.style && curMtStyle !== mtStr) svg.style.marginTop = mtStr;
      syncPannable();
      livingGrid.syncViewport(vp.k);
      if (useCanvasScene && !inCommit) renderCanvasScene();
      overlay.scheduleTick();
    };
    const resetViewport = () => {
      cancelPendingWheel();
      vp.autoFitK = computeAutoFitK();
      vp.k = vp.autoFitK;
      vp.userControlled = false;
      applyTransform(true);
      setScroll(0, 0, true);
      if (isVirtualized || useCanvasScene) syncVirtualWindow({ force: true });
      syncBackdropGraph({ orientation, zoom: vp.k, nodes: viewModel.nodes, pos: layout.pos });
      renderControls();
    };
    const centerOnBox = (box, skipVirtSchedule = false) => {
      if (box) {
        setScroll(
          cachedSvgOffL + (box.x + box.w / 2) * vp.k - containerW / 2,
          cachedSvgOffT + (box.y + box.h / 2) * vp.k - viewH / 2,
          skipVirtSchedule
        );
      }
    };
    const centerOnRunning = () => {
      if (firstRunningKey) centerOnBox(layout.pos.get(firstRunningKey));
    };
    const pickOrientation = (width) => width < 452 ? 'TD' : manualOrientation || N.ui?.getGraphOrientation?.() || N.store?.getState?.()?.prefs?.graphOrientation || 'TD';
    const cancelTipHide = () => {
      if (tipHideTimer) { clearTimeout(tipHideTimer); tipHideTimer = null; }
    };
    const cancelTipOpen = () => {
      if (tipOpenTimer) { clearTimeout(tipOpenTimer); tipOpenTimer = null; }
      tipOpenTimerKey = '';
    };
    const restoreHostTip = () => {
      if (tipHostRefs && tipHostRefs.tip && tipHostRefs._savedTip !== undefined) {
        if (tipHostRefs.tip.textContent === '') tipHostRefs.tip.textContent = tipHostRefs._savedTip;
        delete tipHostRefs._savedTip;
      }
      tipHostRefs = null;
    };
    const effectiveTipKey = () => hoverChainKey || focusChainKey || '';
    const syncActiveChain = () => {
      const prevSig = lastHighlightSig;
      applyHighlights();
      if (useCanvasScene && lastHighlightSig !== prevSig) renderCanvasScene(mountedCanvasKeys, true);
    };
    const clearTipDom = () => {
      const hadKey = Boolean(tipNodeKey);
      tipNodeKey = '';
      if (tipBadgeEl) {
        tipBadgeEl.classList?.remove('is-tip-open');
        tipBadgeEl = null;
      }
      restoreHostTip();
      if (tipEl) {
        gyroUnregisterSubtree(tipEl);
        clearEl(tipEl);
        if (tipEl.style) tipEl.style.display = 'none';
        tipEl.setAttribute?.('data-open', 'false');
        tipEl.removeAttribute?.('data-node-key');
      }
      if (hadKey && !destroyed) overlay.scheduleTick();
    };
    const hideModelTip = (immediate = false) => {
      cancelTipHide();
      if (immediate) cancelTipOpen();
      if (!immediate && tipHovered) return;
      tipHovered = false;
      const hadHoverChain = Boolean(hoverChainKey);
      hoverChainKey = '';
      clearTipDom();
      if (hadHoverChain) syncActiveChain();
    };
    const scheduleTipHide = (ms = 160) => {
      cancelTipHide();
      if (!hoverChainKey) return;
      tipHideTimer = setTimeout(() => {
        tipHideTimer = null;
        if (!destroyed && !tipHovered && hoverChainKey) {
          hoverChainKey = '';
          syncSheetAndChain();
        }
      }, ms);
    };
    const onTipPointerEnter = () => { tipHovered = true; cancelTipHide(); };
    const onTipPointerLeave = () => {
      tipHovered = false;
      if (hoverChainKey) scheduleTipHide(120);
    };
    const ensureTipEl = () => {
      if (tipEl || typeof document?.createElement !== 'function') return tipEl;
      const el = document.createElement('div');
      el.className = 'graph-model-tooltip';
      el.setAttribute('role', 'tooltip');
      el.setAttribute('data-open', 'false');
      if (el.style) el.style.display = 'none';
      el.addEventListener?.('pointerenter', onTipPointerEnter);
      el.addEventListener?.('pointerleave', onTipPointerLeave);
      const surface = viewport.parentElement || viewport;
      surface.appendChild?.(el);
      tipEl = el;
      return el;
    };
    const positionModelTip = (key) => {
      if (!tipEl || !key) return;
      const box = layout.pos.get(key);
      if (!box) return;
      const surface = viewport.parentElement || viewport;
      const surfW = Math.max(0, surface.clientWidth || containerW || 360);
      const surfH = Math.max(0, surface.clientHeight || viewH || 240);
      const ax = cachedSvgOffL + box.x * vp.k - (viewport.scrollLeft || 0);
      const ay = cachedSvgOffT + box.y * vp.k - (viewport.scrollTop || 0);
      const ch = box.h * vp.k;
      const rect = typeof tipEl.getBoundingClientRect === 'function' ? tipEl.getBoundingClientRect() : null;
      const tipW = (tipEl.offsetWidth || rect?.width || 232);
      const tipH = (tipEl.offsetHeight || rect?.height || 72);
      const placeAbove = (ay + ch + tipH + 10) > Math.max(surfH, tipH + 20) && ay >= (tipH + 10);
      const top = placeAbove ? Math.max(8, Math.round(ay - tipH - 8)) : Math.round(ay + ch + 8);
      const left = Math.max(8, Math.min(Math.max(8, surfW - tipW - 8), Math.round(ax)));
      tipEl.setAttribute?.('data-placement', placeAbove ? 'above' : 'below');
      if (tipEl.style) {
        tipEl.style.left = `${left}px`;
        tipEl.style.top = `${top}px`;
      }
    };
    const showModelTip = (key) => {
      if (destroyed || !key) { clearTipDom(); return; }
      const node = nodeByKey.get(key);
      if (!node || !layout.pos.has(key)) { clearTipDom(); return; }
      const nodeEl = nodeEls.get(key);
      const refs = nodeEl?._refs;
      if (!useCanvasScene && refs?.isProxy) { clearTipDom(); return; }
      const badge = node.modelBadge || (node.modelTag ? N.fmt?.resolveModelBadge?.(node.modelTag, N.state?.models) : null);
      if (!badge || (!badge.fullLabel && !badge.text)) { clearTipDom(); return; }
      cancelTipHide();
      if (tipNodeKey === key && tipEl?.getAttribute?.('data-open') === 'true') {
        positionModelTip(key);
        return;
      }
      if (tipBadgeEl && tipBadgeEl !== refs?.modelPillEl) tipBadgeEl.classList?.remove('is-tip-open');
      restoreHostTip();
      if (refs?.tip && refs.tip.textContent) {
        refs._savedTip = refs.tip.textContent;
        refs.tip.textContent = '';
        tipHostRefs = refs;
      }
      const el = ensureTipEl();
      if (!el) return;
      gyroUnregisterSubtree(el);
      clearEl(el);
      el.textContent = '';
      const sheet = document.createElement('div');
      sheet.className = 'gmt-sheet';
      el.appendChild(sheet);
      const iconSvg = svgEl('svg', { class: 'gmt-icon', width: 44, height: 44, viewBox: '0 0 24 24', 'aria-hidden': 'true' });
      sheet.appendChild(iconSvg);
      const dims = populateModelBadge(iconSvg, badge, {
        variant: 'sheet', size: 44, allowGyro: true, hideChit: true, suppressHitRect: true, suppressNativeTip: true,
      });
      if (dims?.rawW && dims?.rawH && (dims.rawW !== 24 || dims.rawH !== 24)) {
        iconSvg.setAttribute('viewBox', `0 0 ${dims.rawW} ${dims.rawH}`);
      }
      const info = document.createElement('div');
      info.className = 'gmt-info';
      const line1 = document.createElement('div');
      line1.className = 'gmt-line1';
      const nameSpan = document.createElement('span');
      nameSpan.className = 'gmt-name';
      nameSpan.textContent = String(badge.baseName || badge.fullLabel || badge.text || '');
      line1.appendChild(nameSpan);
      const rawVer = String(node.modelVersion || badge.version || '').trim();
      if (rawVer) {
        const verSpan = document.createElement('span');
        verSpan.className = 'gmt-ver mono';
        verSpan.textContent = /^v/i.test(rawVer) ? rawVer : `v${rawVer}`;
        line1.appendChild(verSpan);
      }
      info.appendChild(line1);
      const effortStr = String(badge.effort || '').trim();
      const tokStr = node.tokenLabel ? String(node.tokenLabel).trim() : '';
      if (effortStr || tokStr) {
        const line2 = document.createElement('div');
        line2.className = 'gmt-line2';
        if (effortStr) {
          const effKey = effortStr.toLowerCase();
          const pipCount = (effKey === 'high' || effKey === 'xhigh' || effKey === 'max' || effKey === 'highest' || effKey === 'thinking') ? 3
            : (effKey === 'medium' || effKey === 'med') ? 2 : 1;
          const effSpan = document.createElement('span');
          effSpan.className = 'gmt-effort';
          effSpan.setAttribute?.('aria-label', `Thinking: ${effortStr}`);
          const pipsSpan = document.createElement('span');
          pipsSpan.className = 'gmt-pips';
          pipsSpan.setAttribute?.('aria-hidden', 'true');
          for (let pi = 0; pi < 3; pi += 1) {
            const dotEl = document.createElement('i');
            if (pi < pipCount) dotEl.className = 'is-on';
            pipsSpan.appendChild(dotEl);
          }
          effSpan.appendChild(pipsSpan);
          const effTxt = document.createElement('span');
          effTxt.className = 'gmt-effort-text';
          effTxt.textContent = effortStr;
          effSpan.appendChild(effTxt);
          line2.appendChild(effSpan);
        }
        if (tokStr) {
          const tokSpan = document.createElement('span');
          tokSpan.className = 'gmt-tokens mono';
          tokSpan.textContent = `${tokStr} tok`;
          line2.appendChild(tokSpan);
        }
        info.appendChild(line2);
      }
      sheet.appendChild(info);
      el.setAttribute('data-node-key', key);
      el.setAttribute('data-open', 'true');
      if (el.style) el.style.display = '';
      tipNodeKey = key;
      tipBadgeEl = refs?.modelPillEl || null;
      tipBadgeEl?.classList?.add('is-tip-open');
      positionModelTip(key);
      overlay.scheduleTick();
    };
    const syncSheetAndChain = () => {
      syncActiveChain();
      const want = effectiveTipKey();
      if (want) showModelTip(want);
      else clearTipDom();
    };
    const notifyCardLink = (forceEmpty = false) => {
      const k = forceEmpty ? '' : (hoveredNodeKey || focusChainKey || '');
      if (k === lastLinkedCardKey) return;
      lastLinkedCardKey = k;
      if (typeof onCardHover !== 'function') return;
      if (!k) { onCardHover(null); return; }
      const node = findNode(k);
      onCardHover(node || { key: k, kind: k.startsWith('task:') ? 'task' : '', id: k.startsWith('task:') ? k.slice(5) : '' });
    };
    const dismissHoverAndFocusTip = () => {
      cancelTipOpen();
      focusChainKey = '';
      hoverChainKey = '';
      hideModelTip(true);
      syncActiveChain();
      notifyCardLink();
    };
    const startHoverSheetTimer = (key) => {
      cancelTipHide();
      if (!key) return;
      if (hoverChainKey && hoverChainKey !== key) {
        hoverChainKey = '';
        syncSheetAndChain();
      }
      if (tipOpenTimerKey === key) return;
      cancelTipOpen();
      tipOpenTimerKey = key;
      if (hoverChainKey === key) {
        syncSheetAndChain();
        return;
      }
      tipOpenTimer = setTimeout(() => {
        tipOpenTimer = null;
        if (destroyed || tipOpenTimerKey !== key) return;
        hoverChainKey = key;
        syncSheetAndChain();
      }, 250);
    };
    const clearHoverAttrs = (skipSync = false) => {
      for (const el of [hoveredNodeEl, hoveredDockEl, hoveredEdgeEl, hoveredEdgeLabelEl]) el?.removeAttribute('data-hover');
      hoveredNodeEl = hoveredDockEl = hoveredEdgeEl = hoveredEdgeLabelEl = null;
      const prevHK = hoveredNodeKey;
      hoveredNodeKey = '';
      hoveredHoverKey = '';
      if (!skipSync) {
        notifyCardLink();
        if (prevHK && !destroyed) {
          if ((isVirtualized && useProxyLod) || useCanvasScene) syncVirtualWindow({ force: true });
          overlay.scheduleTick();
        }
      }
    };
    const dropDock = (k, ex) => {
      if (!ex) return;
      if (ex === hoveredDockEl) hoveredDockEl = null;
      gyroUnregisterSubtree(ex);
      removeEl(ex);
      dockEls.delete(k);
    };
    const attachDock = (n, box, ex, target) => {
      const wasH = ex && ex === hoveredDockEl;
      if (ex) {
        gyroUnregisterSubtree(ex);
        removeEl(ex);
      }
      const dk = createDockElement(n, box, sharedDefs);
      if (dk) {
        if (wasH) {
          dk.setAttribute('data-hover', 'true');
          hoveredDockEl = dk;
        }
        dockEls.set(n.key, dk);
        (target || docksLayer).appendChild(dk);
        return true;
      }
      if (wasH) hoveredDockEl = null;
      dockEls.delete(n.key);
      return false;
    };
    const syncRovingTabindex = () => {
      if (!viewModel.nodes.length || !nodeEls.size) return;
      if (!focusedKey || !nodeEls.has(focusedKey)) {
        focusedKey = (selectedKey && nodeEls.has(selectedKey)) ? selectedKey
          : (nodeEls.has(viewModel.nodes[0].key) ? viewModel.nodes[0].key : nodeEls.keys().next().value);
      }
      const sig = `${focusedKey || ''}|${mountedEpoch}`;
      if (sig === lastTabindexSig) return;
      lastTabindexSig = sig;
      for (const [k, el] of nodeEls) {
        const want = k === focusedKey ? '0' : '-1';
        if (el._refs) {
          if (el._refs.tabIndex === want) continue;
          el._refs.tabIndex = want;
        }
        el.setAttribute('tabindex', want);
      }
    };

    function applyHighlights() {
      const candAnchor = hoverChainKey || focusChainKey || selectedKey;
      const anchor = candAnchor && (useCanvasScene ? nodeByKey.has(candAnchor) : nodeEls.has(candAnchor)) ? candAnchor : null;
      const hSig = `${selectedKey || ''}|${hoverChainKey || ''}|${focusChainKey || ''}|${anchor || ''}|${topoSig}|${mountedEpoch}`;
      if (hSig === lastHighlightSig) return;
      lastHighlightSig = hSig;
      const chain = anchor ? walkGraphChain(anchor, adjUp, adjDown) : null;
      activeChainResult = chain;
      const svgSel = chain ? 'true' : 'false';
      if (lastSvgSelected !== svgSel) {
        lastSvgSelected = svgSel;
        svg.setAttribute('data-selected', svgSel);
      }
      for (const [k, el] of nodeEls) {
        const isSel = k === selectedKey;
        const isChain = Boolean(!isSel && chain?.activeNodes.has(k));
        const isPointed = Boolean(pointedKey && k === pointedKey);
        const sig = `${isSel ? 1 : 0}|${isChain ? 1 : 0}|${isPointed ? 1 : 0}`;
        if (el._refs) {
          if (el._refs.hiSig === sig) continue;
          el._refs.hiSig = sig;
        }
        el.classList.toggle('is-selected', isSel);
        el.setAttribute('aria-pressed', String(isSel));
        el.classList.toggle('is-chain', isChain);
        el.classList.toggle('is-pointed', isPointed);
      }
      for (const [k, el] of edgeEls) {
        const hi = Boolean(chain?.activeEdges.has(k));
        const sig = hi ? '1' : '0';
        if (el._refs) {
          if (el._refs.hiSig === sig) continue;
          el._refs.hiSig = sig;
        }
        el.classList.toggle('is-highlighted', hi);
        el._refs?.lblGroup?.classList.toggle('is-highlighted', hi);
      }
    }

    function computeViewRects() {
      const vw = Math.max(1, containerW || viewport.clientWidth || 360);
      const vh = Math.max(1, viewH || viewport.clientHeight || 240);
      const sl = viewport.scrollLeft || 0;
      const st = viewport.scrollTop || 0;
      const invK = 1 / Math.max(0.05, vp.k);
      const vx0 = (sl - cachedSvgOffL) * invK;
      const vy0 = (st - cachedSvgOffT) * invK;
      const vx1 = (sl - cachedSvgOffL + vw) * invK;
      const vy1 = (st - cachedSvgOffT + vh) * invK;
      const overX = Math.min(240, vw * 0.25) * invK;
      const overY = Math.min(240, vh * 0.25) * invK;
      return {
        vis: { x0: vx0, y0: vy0, x1: vx1, y1: vy1 },
        mount: { x0: vx0 - overX, y0: vy0 - overY, x1: vx1 + overX, y1: vy1 + overY },
      };
    }

    function boxIntersects(b, r) {
      return b && (b.x + b.w) >= r.x0 && b.x <= r.x1 && (b.y + (b.fh || b.h)) >= r.y0 && b.y <= r.y1;
    }

    function computeGyroAllocation(inVisKeys, badgeCache) {
      if (isGyroHidden(svg)) return { allowed: new Set(), prios: new Map() };
      const candidates = [];
      const prios = new Map();
      const visRect = inVisKeys ? null : computeViewRects().vis;
      for (const [k, el] of nodeEls) {
        if (el._refs?.isProxy) continue;
        const node = nodeByKey.get(k);
        if (!node) continue;
        let badge = badgeCache.get(k);
        if (badge === undefined) {
          badge = node.modelBadge || (node.modelTag ? N.fmt?.resolveModelBadge?.(node.modelTag, N.state?.models) : null) || null;
          badgeCache.set(k, badge);
        }
        if (!badge || badge.pack !== 'physics' || badge.kind === 'pill') continue;
        const inVis = inVisKeys ? inVisKeys.has(k) : boxIntersects(layout.pos.get(k), visRect);
        const b = node.bucket || '';
        const bPrio = b === 'running' ? 200 : (b === 'failed' || b === 'blocked') ? 100 : b === 'waiting' ? 50 : b === 'ok' ? 10 : 0;
        const basePrio = (k === selectedKey ? 1000 : 0) + (k === hoveredNodeKey ? 400 : 0) + bPrio;
        const score = basePrio + (inVis ? 500 : 0);
        prios.set(k, { prio: basePrio, inVis });
        candidates.push({ key: k, prio: score });
      }
      if (candidates.length <= GYRO_MAX_ACTIVE) return { allowed: null, prios };
      candidates.sort((a, b) => b.prio - a.prio);
      const allowed = new Set();
      for (let i = 0; i < GYRO_MAX_ACTIVE; i++) allowed.add(candidates[i].key);
      return { allowed, prios };
    }

    function patchNodeState(node, el, allowEcho, skin, allowGyro, gyroMeta, badgeCache, badgeOpts) {
      if (!patchNodeElement(node, el, skin, allowGyro, gyroMeta, badgeCache, badgeOpts)) return;
      const prev = prevBuckets.get(node.key);
      if (allowEcho && !el._refs?.isProxy && prev && prev !== node.bucket && node.shape !== 'cluster') {
        el.classList.remove('state-echo');
        if (typeof root.requestAnimationFrame === 'function') {
          root.requestAnimationFrame(() => { if (!destroyed && el.isConnected) el.classList.add('state-echo'); });
        } else el.classList.add('state-echo');
        if (echoTimers.has(node.key)) clearTimeout(echoTimers.get(node.key));
        echoTimers.set(node.key, setTimeout(() => {
          echoTimers.delete(node.key);
          if (!destroyed) el.classList.remove('state-echo');
        }, 860));
      }
    }

    function patchStates(allowEcho, inVisKeys = null) {
      const skin = getDockProgressStyle();
      const badgeCache = new Map();
      const badgeOpts = overlay.isSupported() ? { useSharedOverlay: true } : null;
      const { allowed: gyroAllowed, prios: gyroPrios } = computeGyroAllocation(inVisKeys, badgeCache);
      // Demote nodes losing a Gyro slot before promoting new ones so active count stays <= 24.
      if (gyroAllowed) {
        for (const [k, el] of nodeEls) {
          if (el._refs?.hasGyro && !gyroAllowed.has(k)) {
            patchNodeState(nodeByKey.get(k), el, allowEcho, skin, false, gyroPrios.get(k), badgeCache, badgeOpts);
          }
        }
      }
      for (const [k, el] of nodeEls) {
        const allowGyro = !gyroAllowed || gyroAllowed.has(k);
        patchNodeState(nodeByKey.get(k), el, allowEcho, skin, allowGyro, gyroPrios.get(k), badgeCache, badgeOpts);
      }
      for (const [k, el] of edgeEls) {
        const edge = edgeByKey.get(k);
        if (!edge) continue;
        const src = nodeByKey.get(edge.from);
        const dst = nodeByKey.get(edge.to);
        const feeding = Boolean(dst?.bucket === 'running' && src && (src.bucket === 'ok' || src.bucket === 'waiting' || src.bucket === 'running'));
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
        const eSig = `${feeding ? 1 : 0}${issue ? 1 : 0}${blocked ? 1 : 0}${recovery ? 1 : 0}${bypassed ? 1 : 0}`;
        if (el._refs) {
          if (el._refs.stateSig === eSig) continue;
          el._refs.stateSig = eSig;
        }
        el.classList.toggle('is-feeding', feeding);
        el.classList.toggle('is-issue', issue);
        el.classList.toggle('is-blocked', blocked);
        el.classList.toggle('is-recovery', recovery);
        el.classList.toggle('is-bypassed', bypassed);
      }
      applyHighlights();
      syncRovingTabindex();
      overlay.sync(nodeEls);
      gyroPrune();
      gyroSchedule();
    }

    function reconcileAndPatch(wantNodeKeyList, wantNodeKeys, wantEdgeKeyList, wantEdgeKeys, inVisKeys, nextUseProxy, allowEcho) {
      let membershipChanged = false;
      let prevActive = null;
      try {
        prevActive = document.activeElement?.closest?.('[data-node-key]')?.getAttribute('data-node-key') || null;
      } catch (_) {}
      const prevActiveEl = prevActive ? nodeEls.get(prevActive) : null;

      for (const [k, el] of edgeEls) {
        if (wantEdgeKeys.has(k)) continue;
        if (el === hoveredEdgeEl || hoveredHoverKey === `e:${k}`) clearHoverAttrs(true);
        if (el._refs?.lblGroup) removeEl(el._refs.lblGroup);
        removeEl(el);
        edgeEls.delete(k);
        membershipChanged = true;
      }
      for (const [k, el] of nodeEls) {
        if (wantNodeKeys.has(k)) continue;
        if (el === hoveredNodeEl || k === hoveredNodeKey) clearHoverAttrs(true);
        if (echoTimers.has(k)) {
          clearTimeout(echoTimers.get(k));
          echoTimers.delete(k);
        }
        gyroUnregisterSubtree(el);
        removeEl(el);
        nodeEls.delete(k);
        dropDock(k, dockEls.get(k));
        membershipChanged = true;
      }

      const edgesFrag = makeFrag();
      const labelsFrag = makeFrag();
      const nodesFrag = makeFrag();
      const docksFrag = makeFrag();
      let [hasNewEdges, hasNewLabels, hasNewNodes, hasNewDocks] = [false, false, false, false];
      const edgesTarget = edgesFrag || edgesLayer;
      const labelsTarget = labelsFrag || labelsLayer;
      const nodesTarget = nodesFrag || nodesLayer;
      const docksTarget = docksFrag || docksLayer;

      for (let i = 0; i < wantEdgeKeyList.length; i++) {
        const ek = wantEdgeKeyList[i];
        const e = edgeByKey.get(ek);
        if (!e) continue;
        const s = layout.pos.get(e.from);
        const d = layout.pos.get(e.to);
        if (!s || !d) continue;
        const ekSig = `${e.kind || ''}|${e.isBranchCondition ? 1 : 0}|${e.label || ''}`;
        const sdSig = edgeEndpointSig(s, d, orientation);
        const ex = edgeEls.get(ek);
        if (ex && ex._refs?.edgeKindSig === ekSig) {
          if (ex._refs.srcDstSig !== sdSig) {
            ex._refs.srcDstSig = sdSig;
            updateEdgeGeometry(ex, edgeGeometry(s, d, orientation));
          }
          continue;
        }
        if (ex) {
          if (ex === hoveredEdgeEl) hoveredEdgeEl = hoveredEdgeLabelEl = null;
          if (ex._refs?.lblGroup) removeEl(ex._refs.lblGroup);
          removeEl(ex);
        }
        const el = createEdgeElement(e, edgeGeometry(s, d, orientation), markerId);
        el._refs.edgeKindSig = ekSig;
        el._refs.srcDstSig = sdSig;
        edgeEls.set(ek, el);
        edgesTarget.appendChild(el);
        hasNewEdges = true;
        if (el._refs?.lblGroup) {
          labelsTarget.appendChild(el._refs.lblGroup);
          hasNewLabels = true;
        }
        membershipChanged = true;
      }

      const liveDocks = new Set();
      for (let i = 0; i < wantNodeKeyList.length; i++) {
        const nk = wantNodeKeyList[i];
        const n = nodeByKey.get(nk);
        const box = layout.pos.get(nk);
        if (!n || !box) continue;
        const isDense = n.shape === 'rect' && Boolean(n.dense);
        const wantLod = (nextUseProxy && nk !== selectedKey && nk !== hoveredNodeKey) ? 'proxy' : 'full';
        const kindSig = `${n.shape || ''}|${isDense ? 1 : 0}|${wantLod}`;
        const ex = nodeEls.get(nk);
        if (ex && ex._refs?.kindSig === kindSig) {
          updateNodeGeometry(ex, n, box);
        } else {
          if (ex) {
            if (ex === hoveredNodeEl) hoveredNodeEl = null;
            gyroUnregisterSubtree(ex);
            removeEl(ex);
          }
          const el = wantLod === 'proxy' ? createProxyNodeElement(n, box) : createNodeElement(n, box, markerId, sharedDefs);
          el._refs.kindSig = kindSig;
          nodeEls.set(nk, el);
          nodesTarget.appendChild(el);
          hasNewNodes = true;
          membershipChanged = true;
        }
        const exDock = dockEls.get(nk);
        if (wantLod === 'full' && n.dock && box.dockM) {
          liveDocks.add(nk);
          const cSig = dockContentSig(box, n.dock);
          if ((exDock && exDock._dockMeta?.contentSig === cSig) || (exDock && patchDockElement?.(exDock, n, box, sharedDefs))) {
            const dx = box.x - exDock._dockMeta.baseX;
            const dy = box.y - exDock._dockMeta.baseY;
            const nextTx = (dx || dy) ? tx(dx, dy) : '';
            if (exDock._dockMeta.lastTx !== nextTx) {
              exDock._dockMeta.lastTx = nextTx;
              if (nextTx) exDock.setAttribute('transform', nextTx);
              else exDock.removeAttribute('transform');
            }
          } else if (attachDock(n, box, exDock, docksTarget)) {
            const dk = dockEls.get(nk);
            if (dk?._dockMeta) { dk._dockMeta.lastTx = ''; dk._dockMeta.isDim = false; }
            hasNewDocks = true;
            membershipChanged = true;
          }
        } else if (exDock) {
          dropDock(nk, exDock);
          membershipChanged = true;
        }
      }
      for (const [k, ex] of dockEls) if (!liveDocks.has(k)) { dropDock(k, ex); membershipChanged = true; }

      if (edgesFrag && hasNewEdges) edgesLayer.appendChild(edgesFrag);
      if (labelsFrag && hasNewLabels) labelsLayer.appendChild(labelsFrag);
      if (nodesFrag && hasNewNodes) nodesLayer.appendChild(nodesFrag);
      if (docksFrag && hasNewDocks) docksLayer.appendChild(docksFrag);

      const nextManyEdges = edgeEls.size > MANY_EDGES_THRESHOLD;
      if (nextManyEdges !== lastManyEdges) {
        lastManyEdges = nextManyEdges;
        if (nextManyEdges) svg.setAttribute('data-many-edges', '1');
        else svg.removeAttribute('data-many-edges');
      }
      if (membershipChanged) mountedEpoch += 1;
      useProxyLod = nextUseProxy;
      patchStates(allowEcho, inVisKeys);
      if (prevActive && nodeEls.has(prevActive) && nodeEls.get(prevActive) !== prevActiveEl) {
        nodeEls.get(prevActive).focus({ preventScroll: true });
      }
    }

    function syncVirtualWindow(opts = {}) {
      if (destroyed || (!isVirtualized && !useCanvasScene)) return;
      const sl = viewport.scrollLeft || 0;
      const st = viewport.scrollTop || 0;
      if (useCanvasScene) {
        const vSig = `C|${sl}|${st}|${vp.k.toFixed(3)}|${containerW}|${viewH}|${selectedKey || ''}|${hoveredNodeKey || ''}|${focusedKey || ''}|${virtEpoch}`;
        if (!opts.force && vSig === lastVirtSig) return;
        lastVirtSig = vSig;
        const pinList = [];
        const pinSet = new Set();
        for (const pin of [selectedKey, hoveredNodeKey, focusedKey]) {
          if (pin && !pinSet.has(pin) && nodeByKey.has(pin) && layout.pos.has(pin)) { pinSet.add(pin); pinList.push(pin); }
        }
        if (!pinList.length && viewModel.nodes.length && layout.pos.has(viewModel.nodes[0].key)) {
          pinSet.add(viewModel.nodes[0].key);
          pinList.push(viewModel.nodes[0].key);
        }
        mountedCanvasKeys = pinSet;
        reconcileAndPatch(pinList, pinSet, [], EMPTY_SET, pinSet, false, Boolean(opts.allowEcho));
        renderCanvasScene(pinSet, Boolean(opts.deferredCanvas));
        return;
      }
      if (!spatialIndex) return;
      const vSig = `${sl}|${st}|${vp.k.toFixed(3)}|${containerW}|${viewH}|${selectedKey || ''}|${hoveredNodeKey || ''}|${virtEpoch}`;
      if (!opts.force && vSig === lastVirtSig) return;
      lastVirtSig = vSig;
      const { vis, mount } = computeViewRects();
      const hit = spatialIndex.query(mount.x0, mount.y0, mount.x1, mount.y1);
      const inVisKeys = spatialIndex.queryNodeKeys(vis.x0, vis.y0, vis.x1, vis.y1);
      for (const pin of [selectedKey, hoveredNodeKey, focusedKey]) {
        if (pin && !hit.nodeKeys.has(pin) && nodeByKey.has(pin) && layout.pos.has(pin)) {
          hit.nodeKeys.add(pin);
          hit.nodeKeyList.push(pin);
        }
      }
      const nextUseProxy = vp.k < LOD_PROXY_ZOOM || inVisKeys.size > LOD_PROXY_VISIBLE_MAX;
      reconcileAndPatch(hit.nodeKeyList, hit.nodeKeys, hit.edgeKeyList, hit.edgeKeys, inVisKeys, nextUseProxy, Boolean(opts.allowEcho));
    }

    function scheduleVirtualSync() {
      if (destroyed || (!isVirtualized && !useCanvasScene) || virtRaf) return;
      if (typeof root.requestAnimationFrame === 'function') {
        virtRaf = root.requestAnimationFrame(() => {
          virtRaf = 0;
          if (!destroyed) syncVirtualWindow();
        });
      } else {
        syncVirtualWindow();
      }
    }

    function renderControls() {
      if (!controlsEl) return;
      if (!viewModel.nodes.length) {
        if (lastControlsSig !== '') {
          lastControlsSig = '';
          controlsEl.innerHTML = '';
          rectDirty = true;
        }
        return;
      }
      const overflows = Math.ceil(layout.contentW * vp.k) > containerW + 2 || Math.ceil(layout.contentH * vp.k) > viewH + 2;
      const showFollow = hasRunning && (overflows || vp.userControlled);
      const showReset = vp.userControlled;
      const showCollapse = expandedClusters.size > 0;
      const showOrient = containerW >= 760 && layout.layers.length >= 2;
      const showLegend = legendItems.length > 1;
      const showZoom = overflows || Math.abs(vp.k - vp.autoFitK) > 0.01 || viewModel.nodes.length >= 4;
      const cSig = `${showFollow ? (vp.followActive ? 2 : 1) : 0}|${showReset ? 1 : 0}|${showCollapse ? 1 : 0}|${showOrient ? orientation : ''}|${showLegend ? 1 : 0}|${showZoom ? 1 : 0}`;
      if (cSig === lastControlsSig) return;
      lastControlsSig = cSig;
      controlsEl.innerHTML = buildGraphControlsHTML({
        showFollow, followActive: vp.followActive, showReset, showCollapse, showOrient, orientation, showLegend, showZoom,
      });
      rectDirty = true;
    }
    function clearLayers() {
      clearHoverAttrs(true);
      hideModelTip(true);
      for (const t of echoTimers.values()) clearTimeout(t);
      echoTimers.clear();
      for (const el of nodeEls.values()) gyroUnregisterSubtree(el);
      for (const el of dockEls.values()) gyroUnregisterSubtree(el);
      nodeEls.clear();
      dockEls.clear();
      edgeEls.clear();
      edgesLayer.innerHTML = '';
      docksLayer.innerHTML = '';
      nodesLayer.innerHTML = '';
      labelsLayer.innerHTML = '';
      lastVirtSig = '';
      lastHighlightSig = '';
      lastTabindexSig = '';
      useProxyLod = false;
      if (lastManyEdges) {
        lastManyEdges = false;
        svg.removeAttribute('data-many-edges');
      }
      mountedEpoch += 1;
      mountedCanvasKeys = EMPTY_SET;
      canvasSceneLoaded = false;
      if (useCanvasScene) canvasHost.clear();
      overlay.clear(false);
      clearSharedDefs();
      gyroPrune();
    }
    function rebuildAdj(edges) {
      ({ adjUp, adjDown } = buildAdjacencyMaps(edges));
    }
    function commit(model) {
      if (destroyed) return;
      if (isOccluded()) { rawModel = model; transientReleased = true; return; }
      transientReleased = false;
      cancelPendingWheel();
      ensureLivingGrid();
      stats.commits += 1;
      rawModel = model;
      legendItems = model.legend || [];
      const isNewGraph = model.graphId !== currentGraphId;
      if (isNewGraph) {
        currentGraphId = model.graphId;
        expandedClusters.clear();
        clearDockPages();
        prevBuckets.clear();
        layoutCache.clear();
        clearLayers();
        focusedKey = manualOrientation = null;
        topoSig = '';
        activeLayoutKey = '';
        lastTransformSig = '';
        lastCritFlushAt = -Infinity;
        vp = { tx: 0, ty: 0, k: 1, autoFitK: 1, userControlled: false, followActive: false };
      }
      selectedKey = model.selectedKey || null;
      if (!model.nodes.length) {
        topoSig = 'empty';
        activeLayoutKey = '';
        viewModel = { nodes: [], edges: [] };
        nodeByKey = new Map();
        edgeByKey = new Map();
        adjUp = new Map();
        adjDown = new Map();
        layerIndexByKey = new Map();
        spatialIndex = null;
        isVirtualized = false;
        useCanvasScene = false;
        canvasHost.clear();
        hasRunning = false;
        firstRunningKey = '';
        lastTransformSig = '';
        clearLayers();
        setAttrs(svg, { width: 0, height: 0 });
        if (svg.style) svg.style.marginTop = '0px';
        svg.classList.add('hidden');
        if (emptyEl) {
          emptyEl.textContent = model.emptyText || 'Nothing to display.';
          emptyEl.classList.remove('hidden');
        }
        syncBackdropGraph({ orientation, zoom: vp.k, nodes: [], pos: null });
        return renderControls();
      }
      svg.classList.remove('hidden');
      emptyEl?.classList.add('hidden');
      if (isNewGraph || topoSig === '' || topoSig === 'empty') rectDirty = true;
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
      const rawLayoutW = containerW >= 500 ? containerW - 20 : containerW;
      const layoutW = Math.max(280, Math.round(rawLayoutW / 32) * 32);
      const qW = Math.max(280, Math.round(containerW / 32) * 32);
      const qH = Math.max(160, Math.round(viewH / 32) * 32);
      const hadPrev = !isNewGraph && topoSig !== '' && topoSig !== 'empty';
      const prevOrientation = orientation;
      orientation = model.orientation || pickOrientation(layoutW);
      const orientationChanged = hadPrev && prevOrientation !== orientation;
      if (orientationChanged) vp.userControlled = false;

      const cNodes = clustered.nodes;
      const cEdges = clustered.edges;
      nodeByKey = new Map();
      hasRunning = false;
      firstRunningKey = '';
      const nodeSigParts = new Array(cNodes.length);
      for (let i = 0; i < cNodes.length; i++) {
        const n = cNodes[i];
        nodeByKey.set(n.key, n);
        if (!hasRunning && n.bucket === 'running') { hasRunning = true; firstRunningKey = n.key; }
        nodeSigParts[i] = `${n.key}:${n.shape}:${n.dense ? 1 : 0}`;
      }
      edgeByKey = new Map();
      const edgeSigParts = new Array(cEdges.length);
      for (let i = 0; i < cEdges.length; i++) {
        const e = cEdges[i];
        edgeByKey.set(e.key, e);
        edgeSigParts[i] = `${e.key}:${e.from}>${e.to}:${e.isBranchCondition ? 1 : 0}:${e.label || ''}`;
      }
      const nextTopoSig = `${currentGraphId}|${orientation}|${nodeSigParts.join(';')}|${edgeSigParts.join(';')}`;
      const isTopoChange = nextTopoSig !== topoSig;
      const dockSig = computeDockLayoutSig(cNodes);
      const layoutKey = `${nextTopoSig}#${dockSig}#${layoutW}#${orientation}#${qH}#${curUiScale}#${qW}`;
      const prevLayout = layout;
      let cached = layoutCache.get(layoutKey);
      let layoutChanged = false;
      if (cached) {
        stats.layoutCacheHits += 1;
        layout = cached.layout;
        layoutChanged = layout !== prevLayout || layoutKey !== activeLayoutKey;
        // Refresh LRU order.
        layoutCache.delete(layoutKey);
        layoutCache.set(layoutKey, cached);
      } else {
        stats.layoutCacheMisses += 1;
        const layoutFn = N.graph?.computeLayout || computeLayout;
        layout = layoutFn(cNodes, cEdges, layoutW, orientation, qH, curUiScale, qW);
        if (layoutCache.size >= LAYOUT_CACHE_MAX) layoutCache.delete(layoutCache.keys().next().value);
        cached = { layout, spatialIndex: null, layerIndexByKey: null };
        layoutCache.set(layoutKey, cached);
        layoutChanged = true;
      }
      activeLayoutKey = layoutKey;
      viewModel = clustered;
      topoSig = nextTopoSig;
      if (hoveredNodeKey && !nodeByKey.has(hoveredNodeKey)) clearHoverAttrs(true);
      else if (hoveredHoverKey.startsWith('e:') && !edgeByKey.has(hoveredHoverKey.slice(2))) clearHoverAttrs(true);
      const staleHover = Boolean(hoverChainKey && !nodeByKey.has(hoverChainKey));
      const staleFocus = Boolean(focusChainKey && !nodeByKey.has(focusChainKey));
      if (staleHover) { cancelTipOpen(); hoverChainKey = ''; }
      if (staleFocus) focusChainKey = '';
      const restoreFocusTipAfterCommit = staleHover && Boolean(focusChainKey) && tipNodeKey !== focusChainKey;
      if (tipNodeKey && (!nodeByKey.has(tipNodeKey) || staleHover)) clearTipDom();
      const prevVirt = isVirtualized;
      const prevCanvas = useCanvasScene;
      isVirtualized = cNodes.length > VIRTUAL_NODE_THRESHOLD;
      const wantCanvas = preferCanvas !== false && (preferCanvas === true || isVirtualized);
      useCanvasScene = wantCanvas ? canvasHost.ensureSupported() : false;
      if (prevCanvas && !useCanvasScene) { canvasHost.clear(); canvasSceneLoaded = false; mountedCanvasKeys = EMPTY_SET; }
      if (prevVirt && !isVirtualized && vp.k < minZoom()) vp.k = minZoom();
      if (isTopoChange) rebuildAdj(cEdges);
      if (isTopoChange || layoutChanged || prevVirt !== isVirtualized || prevCanvas !== useCanvasScene) {
        rectDirty = true;
        if (!cached.layerIndexByKey) cached.layerIndexByKey = buildLayerIndex(layout.layers);
        layerIndexByKey = cached.layerIndexByKey;
        if (isVirtualized && !useCanvasScene) {
          if (!cached.spatialIndex) cached.spatialIndex = buildSpatialIndex(cNodes, cEdges, layout.pos);
          spatialIndex = cached.spatialIndex;
        } else spatialIndex = null;
        if (isTopoChange && prevBuckets.size > model.nodes.length + cNodes.length + 32) {
          const rawKeys = new Set();
          for (let i = 0; i < model.nodes.length; i++) rawKeys.add(model.nodes[i].key);
          for (const k of prevBuckets.keys()) if (!rawKeys.has(k) && !nodeByKey.has(k)) prevBuckets.delete(k);
        }
      }
      let fastVisualCanvas = false;
      if (useCanvasScene) {
        if (canvasSceneLoaded && prevCanvas && !isNewGraph && !isTopoChange && !layoutChanged) {
          fastVisualCanvas = canvasHost.updateVisuals({
            width: layout.contentW, height: layout.contentH, nodes: cNodes, edges: cEdges, pos: layout.pos,
            orientation, selectedKey, hoveredKey: hoveredNodeKey, livingGridOn: livingGrid.getTheme?.() !== 'off',
          });
        }
        if (!fastVisualCanvas) {
          canvasHost.setScene({
            width: layout.contentW, height: layout.contentH, nodes: cNodes, edges: cEdges, pos: layout.pos,
            orientation, selectedKey, hoveredKey: hoveredNodeKey, livingGridOn: livingGrid.getTheme?.() !== 'off',
          });
          canvasSceneLoaded = true;
        }
      } else {
        canvasSceneLoaded = false;
      }
      vp.autoFitK = computeAutoFitK();
      if (!vp.userControlled) vp.k = vp.autoFitK;
      inCommit = true;
      try { applyTransform(isNewGraph || uiScaleChanged || orientationChanged); } finally { inCommit = false; }
      if ((isTopoChange || uiScaleChanged || orientationChanged) && !vp.userControlled) setScroll(0, 0, true);
      else if (!isTopoChange && vp.followActive && !vp.userControlled && firstRunningKey) centerOnBox(layout.pos.get(firstRunningKey), true);

      const allowEcho = hadPrev && !isTopoChange;
      if (isVirtualized || useCanvasScene) {
        virtEpoch += 1;
        syncVirtualWindow({ force: true, allowEcho, deferredCanvas: fastVisualCanvas });
      } else {
        const allNodeKeyList = new Array(cNodes.length);
        const allNodeKeys = new Set();
        for (let i = 0; i < cNodes.length; i++) { allNodeKeyList[i] = cNodes[i].key; allNodeKeys.add(cNodes[i].key); }
        const allEdgeKeyList = new Array(cEdges.length);
        const allEdgeKeys = new Set();
        for (let i = 0; i < cEdges.length; i++) { allEdgeKeyList[i] = cEdges[i].key; allEdgeKeys.add(cEdges[i].key); }
        reconcileAndPatch(allNodeKeyList, allNodeKeys, allEdgeKeyList, allEdgeKeys, null, false, allowEcho);
      }
      if (restoreFocusTipAfterCommit && effectiveTipKey()) showModelTip(effectiveTipKey());
      for (let i = 0; i < model.nodes.length; i++) prevBuckets.set(model.nodes[i].key, model.nodes[i].bucket);
      for (let i = 0; i < cNodes.length; i++) prevBuckets.set(cNodes[i].key, cNodes[i].bucket);
      if (legendEl) {
        let lSig = '';
        for (let i = 0; i < legendItems.length; i++) lSig += (i ? '\x02' : '') + `${legendItems[i].swatch || ''}\x01${legendItems[i].label || ''}`;
        if (lSig !== lastLegendSig) {
          lastLegendSig = lSig;
          legendEl.innerHTML = legendItems.map((it) => `<div class="leg-item">${it.swatch}<span>${N.fmt.esc(it.label)}</span></div>`).join('');
        }
      }
      syncBackdropGraph({ orientation, zoom: vp.k, nodes: viewModel.nodes, pos: layout.pos });
      renderControls();
      // Two frames provide a presentation proxy, not a measured physical display time.
      if (model.graphPaint && typeof root.requestAnimationFrame === 'function'
          && typeof root.dispatchEvent === 'function' && typeof root.CustomEvent === 'function') {
        root.requestAnimationFrame(() => root.requestAnimationFrame(() => {
          if (!destroyed && rawModel === model && !isOccluded()) {
            root.dispatchEvent(new root.CustomEvent('nectere:graph-paint', { detail: model.graphPaint }));
          }
        }));
      }
    }
    function update(model, opts = {}) {
      if (destroyed) return;
      if (isOccluded()) { rawModel = model; cancelCoalesce(); transientReleased = true; return; }
      const nLen = model?.nodes?.length || 0;
      const isFirstOrSwitch = !rawModel || model.graphId !== currentGraphId;
      let hasCrit = false;
      if (!isFirstOrSwitch && model?.nodes) {
        for (let i = 0; i < nLen; i++) {
          const n = model.nodes[i];
          const p = prevBuckets.get(n.key);
          if (p && p !== n.bucket && (n.bucket === 'failed' || n.bucket === 'blocked')) {
            hasCrit = true;
            break;
          }
        }
      }
      const now = nowMs();
      const canCritFlush = hasCrit && (nLen <= 60 || (now - lastCritFlushAt) >= CRIT_FLUSH_MIN_MS);
      if (opts.immediate || isFirstOrSwitch || canCritFlush) {
        if (hasCrit) lastCritFlushAt = now;
        cancelCoalesce();
        return commit(model);
      }
      pendingRaw = model;
      if (hasCrit) pendingCrit = true;
      const baseDelay = nLen < 60 ? 180 : (nLen <= 250 ? 400 : 750);
      const delay = (hasCrit && nLen > 60)
        ? Math.min(baseDelay, Math.max(1, Math.ceil(CRIT_FLUSH_MIN_MS - (now - lastCritFlushAt))))
        : baseDelay;
      const wantDueAt = now + delay;
      if (coalesceTimer && hasCrit && wantDueAt < coalesceDueAt) {
        clearTimeout(coalesceTimer);
        coalesceTimer = null;
      }
      if (!coalesceTimer) {
        coalesceDueAt = wantDueAt;
        coalesceTimer = setTimeout(() => {
          coalesceTimer = null;
          coalesceDueAt = 0;
          if (!pendingRaw || destroyed) return;
          const n = pendingRaw;
          const wasCrit = pendingCrit;
          pendingRaw = null;
          pendingCrit = false;
          if (wasCrit) lastCritFlushAt = nowMs();
          commit(n);
        }, delay);
      }
    }

    const findNode = (key) => nodeByKey.get(key) || null;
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
    const onScroll = () => {
      if (tipNodeKey) hideModelTip(true);
      const curL = viewport.scrollLeft || 0;
      const curT = viewport.scrollTop || 0;
      const dL = curL - lastScrollL;
      const dT = curT - lastScrollT;
      lastScrollL = curL;
      lastScrollT = curT;
      livingGrid.syncViewport(vp.k);
      if (isVirtualized || useCanvasScene) scheduleVirtualSync();
      overlay.scheduleTick();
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
    };
    viewport.addEventListener('scroll', onScroll, { passive: true });
    const onPointerDown = (e) => {
      if (e.button !== 0 && e.pointerType !== 'touch') return;
      const r = viewport.getBoundingClientRect();
      if (e.clientX - r.left > viewport.clientWidth || e.clientY - r.top > viewport.clientHeight) return;
      sloshPtr = { id: e.pointerId, lx: e.clientX, ly: e.clientY, isTouch: e.pointerType === 'touch', w: Math.max(240, r.width || 360), h: Math.max(240, r.height || 480) };
      if (sloshPtr.isTouch) return; // Keep backdrop motion while the browser handles touch scrolling.
      if (viewport.scrollWidth <= viewport.clientWidth + 2 && viewport.scrollHeight <= viewport.clientHeight + 2 && Math.abs(vp.k - vp.autoFitK) <= 0.01) return;
      drag = { id: e.pointerId, sx: e.clientX, sy: e.clientY, sl: viewport.scrollLeft, st: viewport.scrollTop, moved: false };
    };
    viewport.addEventListener('pointerdown', onPointerDown);
    const onPointerMove = (e) => {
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
      if (!drag || e.pointerId !== drag.id) {
        if (useCanvasScene && e.pointerType !== 'touch' && !e.target?.closest?.('[data-node-key]')) {
          const hit = canvasHost.hitTest(e.clientX, e.clientY, cachedSvgOffL, cachedSvgOffT, vp.k) || '';
          if (hit) startHoverSheetTimer(hit);
          else {
            cancelTipOpen();
            if (hoverChainKey) scheduleTipHide(150);
          }
          if (hit !== hoveredNodeKey) {
            clearHoverAttrs(true);
            if (hit) { hoveredNodeKey = hit; hoveredHoverKey = `n:${hit}`; }
            notifyCardLink();
            syncVirtualWindow({ force: true });
          }
        }
        return;
      }
      const [dx, dy] = [e.clientX - drag.sx, e.clientY - drag.sy];
      if (!drag.moved && Math.hypot(dx, dy) > 5) {
        drag.moved = true;
        if (tipNodeKey) hideModelTip(true);
        viewport.classList.add('is-dragging');
        try { viewport.setPointerCapture(e.pointerId); } catch (_) {}
      }
      if (!drag.moved) return;
      setScroll(drag.sl - dx, drag.st - dy);
      vp.userControlled = true;
      vp.followActive = false;
    };
    viewport.addEventListener('pointermove', onPointerMove);
    const endDrag = (e) => {
      if (sloshPtr && e.pointerId === sloshPtr.id) sloshPtr = null;
      if (!drag || e.pointerId !== drag.id) return;
      if (drag.moved) {
        suppressClick = true;
        if (suppressClickTimer) clearTimeout(suppressClickTimer);
        suppressClickTimer = setTimeout(() => { suppressClickTimer = null; if (!destroyed) suppressClick = false; }, 40);
        renderControls();
      }
      viewport.classList.remove('is-dragging');
      drag = null;
    };
    const onVpPointerLeave = () => {
      livingGrid.onPointerLeave();
      cancelTipOpen();
      if (useCanvasScene && hoveredNodeKey) clearHoverAttrs(false);
      if (useCanvasScene && hoverChainKey) scheduleTipHide(180);
    };
    viewport.addEventListener('pointerup', endDrag);
    viewport.addEventListener('pointercancel', endDrag);
    viewport.addEventListener('pointerleave', onVpPointerLeave);
    const zoomAt = (nextK, cx, cy) => {
      cancelPendingWheel();
      if (nextK === vp.k) return;
      const wx = ((viewport.scrollLeft || 0) + cx - cachedSvgOffL) / vp.k;
      const wy = ((viewport.scrollTop || 0) + cy - cachedSvgOffT) / vp.k;
      vp.k = nextK;
      vp.userControlled = true;
      vp.followActive = false;
      applyTransform(true);
      setScroll(wx * vp.k + cachedSvgOffL - cx, wy * vp.k + cachedSvgOffT - cy);
      if (isVirtualized || useCanvasScene) scheduleVirtualSync();
      renderControls();
    };
    const zoomBy = (f) => zoomAt(Math.min(2.2, Math.max(minZoom(), vp.k * f)), containerW / 2, viewH / 2);
    const flushWheelZoom = () => {
      wheelRaf = 0;
      const pw = pendingWheel;
      pendingWheel = null;
      if (destroyed || !pw) return;
      applyTransform(true);
      setScroll(pw.wx * vp.k + cachedSvgOffL - pw.cx, pw.wy * vp.k + cachedSvgOffT - pw.cy);
      if (isVirtualized || useCanvasScene) scheduleVirtualSync();
      renderControls();
    };
    const onWheel = (e) => {
      if (tipNodeKey) hideModelTip(true);
      if ((!e.ctrlKey && !e.metaKey) || !viewModel.nodes.length) return;
      e.preventDefault();
      if (!cachedVpRect) cachedVpRect = viewport.getBoundingClientRect();
      const r = cachedVpRect;
      viewport.setAttribute?.('data-interacting', '1');
      if (wheelInteractingTimer) clearTimeout(wheelInteractingTimer);
      wheelInteractingTimer = setTimeout(() => {
        wheelInteractingTimer = null;
        cachedVpRect = null;
        if (!destroyed) viewport.removeAttribute?.('data-interacting');
      }, 160);
      const [cx, cy] = [e.clientX - r.left, e.clientY - r.top];
      const nextK = Math.min(2.2, Math.max(minZoom(), vp.k * (e.deltaY < 0 ? 1.12 : 0.89)));
      if (nextK === vp.k) return;
      const sl = pendingWheel ? (pendingWheel.wx * vp.k + cachedSvgOffL - pendingWheel.cx) : (viewport.scrollLeft || 0);
      const st = pendingWheel ? (pendingWheel.wy * vp.k + cachedSvgOffT - pendingWheel.cy) : (viewport.scrollTop || 0);
      pendingWheel = { wx: (sl + cx - cachedSvgOffL) / vp.k, wy: (st + cy - cachedSvgOffT) / vp.k, cx, cy };
      vp.k = nextK;
      vp.userControlled = true;
      vp.followActive = false;
      if (typeof root.requestAnimationFrame === 'function') { if (!wheelRaf) wheelRaf = root.requestAnimationFrame(flushWheelZoom); }
      else flushWheelZoom();
    };
    viewport.addEventListener('wheel', onWheel, { passive: false });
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
    const onControlsClick = (e) => {
      const btn = e.target.closest('[data-gc]');
      if (!btn) return;
      e.stopPropagation();
      gcActions[btn.dataset.gc]?.();
    };
    controlsEl?.addEventListener('click', onControlsClick);
    const onSvgClick = (e) => {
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
      const pageVal = e.target?.closest?.('[data-dock-page]')?.getAttribute('data-dock-page');
      if (pageVal) {
        e.stopPropagation?.();
        const sep = pageVal.lastIndexOf(':');
        if (sep > 0) { setDockBranchPage(pageVal.slice(0, sep), Number(pageVal.slice(sep + 1))); if (rawModel) commit(rawModel); }
        return;
      }
      const key = e.target?.closest?.('[data-node-key]')?.getAttribute('data-node-key')
        || (useCanvasScene ? canvasHost.hitTest(e.clientX, e.clientY, cachedSvgOffL, cachedSvgOffT, vp.k) : null);
      if (!key) return;
      const node = findNode(key);
      if (node?.openChatOnSelect && (e.detail || 0) > 1) return;
      livingGrid.emitPulse(e.clientX, e.clientY, 0.92, false);
      focusedKey = key;
      if (useCanvasScene && !nodeEls.has(key)) syncVirtualWindow({ force: true });
      else syncRovingTabindex();
      activateNode(node, e.shiftKey);
    };
    svg.addEventListener('click', onSvgClick);
    const onSvgDblClick = (e) => {
      if (e.target?.closest?.('[data-hop-conv],[data-subswarm-id],[data-dock-toggle],[data-folded-toggle],[data-dock-page]')) return;
      const key = e.target?.closest?.('[data-node-key]')?.getAttribute('data-node-key')
        || (useCanvasScene ? canvasHost.hitTest(e.clientX, e.clientY, cachedSvgOffL, cachedSvgOffT, vp.k) : null);
      if (!key) {
        if (vp.userControlled) resetViewport();
        return;
      }
      const n = findNode(key);
      if (n && n.shape !== 'cluster' && !n.openChatOnSelect && n.convId) onOpenChat?.(n.convId);
    };
    svg.addEventListener('dblclick', onSvgDblClick);
    const onSvgPointerOver = (e) => {
      if (e.pointerType === 'touch') return;
      const g = e.target?.closest?.('[data-node-key]') || null;
      const kCard = g ? g.getAttribute('data-node-key') : '';
      if (kCard) startHoverSheetTimer(kCard);
      else {
        cancelTipOpen();
        if (hoverChainKey) scheduleTipHide(150);
      }
      const dockG = !g ? (e.target?.closest?.('[data-dock-for]') || null) : null;
      const edgeG = (!g && !dockG) ? (e.target?.closest?.('[data-edge-key]') || null) : null;
      const nextKey = g ? `n:${kCard}`
        : dockG ? `d:${dockG.getAttribute('data-dock-for')}` : edgeG ? `e:${edgeG.getAttribute('data-edge-key')}` : '';
      if (nextKey === hoveredHoverKey) return;
      const prevHK = hoveredNodeKey;
      clearHoverAttrs(true);
      if (!nextKey) {
        notifyCardLink();
        if (prevHK && ((isVirtualized && useProxyLod) || useCanvasScene)) syncVirtualWindow({ force: true });
        return;
      }
      hoveredHoverKey = nextKey;
      if (g || dockG) {
        const k = g ? kCard : dockG.getAttribute('data-dock-for');
        hoveredNodeKey = k || '';
        notifyCardLink();
        if (((isVirtualized && useProxyLod) || useCanvasScene) && (prevHK !== hoveredNodeKey)) syncVirtualWindow({ force: true });
        overlay.scheduleTick();
        hoveredNodeEl = nodeEls.get(k) || g || null;
        hoveredDockEl = dockEls.get(k) || dockG || null;
        hoveredNodeEl?.setAttribute('data-hover', 'true');
        hoveredDockEl?.setAttribute('data-hover', 'true');
        const box = layout.pos.get(k);
        if (box && cachedApplyVpRect) {
          const gx = cachedApplyVpRect.left + cachedSvgOffL + (box.x + box.w * 0.5) * vp.k - (viewport.scrollLeft || 0);
          const gy = cachedApplyVpRect.top + cachedSvgOffT + (box.y + box.h * 0.5) * vp.k - (viewport.scrollTop || 0);
          livingGrid.emitPulse(gx, gy, 0.42, false);
        } else if (hoveredNodeEl && typeof hoveredNodeEl.getBoundingClientRect === 'function') {
          const nr = hoveredNodeEl.getBoundingClientRect();
          if (nr.width > 0) livingGrid.emitPulse(nr.left + nr.width * 0.5, nr.top + nr.height * 0.5, 0.42, false);
        }
      } else if (edgeG) {
        notifyCardLink();
        if (prevHK && isVirtualized && useProxyLod) syncVirtualWindow({ force: true });
        hoveredEdgeEl = edgeG;
        hoveredEdgeLabelEl = edgeG._refs?.lblGroup || null;
        hoveredEdgeEl.setAttribute('data-hover', 'true');
        hoveredEdgeLabelEl?.setAttribute('data-hover', 'true');
      }
    };
    const onSvgPointerLeave = () => {
      cancelTipOpen();
      clearHoverAttrs(false);
      if (hoverChainKey) scheduleTipHide(180);
    };
    const onSvgFocusIn = (e) => {
      const k = e.target?.closest?.('[data-node-key]')?.getAttribute?.('data-node-key');
      if (!k) return;
      focusedKey = k;
      cancelTipOpen();
      cancelTipHide();
      tipHovered = false;
      hoverChainKey = '';
      focusChainKey = k;
      syncSheetAndChain();
      notifyCardLink();
    };
    const onSvgFocusOut = (e) => {
      const rel = e?.relatedTarget || null;
      if (rel && (tipEl?.contains?.(rel) || rel.closest?.('[data-node-key]'))) return;
      focusChainKey = '';
      syncSheetAndChain();
      notifyCardLink();
    };
    svg.addEventListener('pointerover', onSvgPointerOver);
    svg.addEventListener('pointerleave', onSvgPointerLeave);
    svg.addEventListener('focusin', onSvgFocusIn);
    svg.addEventListener('focusout', onSvgFocusOut);
    const onSvgKeyDown = (e) => {
      if (e.key === 'Escape' && (tipNodeKey || hoverChainKey || focusChainKey || tipOpenTimerKey)) {
        dismissHoverAndFocusTip();
        return;
      }
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      const key = e.target.closest('[data-node-key]')?.getAttribute('data-node-key');
      if (!key || !layout.layers.length) return;
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        return activateNode(findNode(key), e.shiftKey);
      }
      const loc = layerIndexByKey.get(key);
      if (!loc) return;
      const [li, si] = loc;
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
      if (!nextNode) return;
      if (!nodeEls.has(nextNode.key) && (isVirtualized || useCanvasScene)) {
        if (useCanvasScene) focusedKey = nextNode.key;
        centerOnBox(layout.pos.get(nextNode.key), true);
        syncVirtualWindow({ force: true });
      }
      if (nodeEls.has(nextNode.key)) {
        e.preventDefault();
        focusedKey = nextNode.key;
        syncRovingTabindex();
        nodeEls.get(nextNode.key).focus();
      }
    };
    svg.addEventListener('keydown', onSvgKeyDown);
    function releaseTransient() {
      if (destroyed) return;
      cancelPendingWheel();
      if (pendingRaw) rawModel = pendingRaw;
      cancelCoalesce();
      if (virtRaf && typeof root.cancelAnimationFrame === 'function') { root.cancelAnimationFrame(virtRaf); virtRaf = 0; }
      useCanvasScene = false;
      canvasSceneLoaded = false;
      mountedCanvasKeys = EMPTY_SET;
      canvasHost.release();
      layoutCache.clear();
      activeLayoutKey = '';
      lastBackdropGraph = null;
      livingGrid.releaseNow?.();
      clearLayers();
      transientReleased = true;
    }
    const flushIfDirty = () => {
      if (!isOccluded() && transientReleased && rawModel && !destroyed) {
        transientReleased = false;
        commit(rawModel);
      }
    };
    const unsubVis = typeof visibilityApi?.subscribe === 'function'
      ? visibilityApi.subscribe(({ paused }) => { if (!paused) flushIfDirty(); })
      : null;
    const unsubDetail = typeof G.subscribeDetail === 'function'
      ? G.subscribeDetail((open) => {
          if (open) {
            if (pendingRaw) { rawModel = pendingRaw; transientReleased = true; }
            cancelCoalesce();
          } else {
            flushIfDirty();
          }
        })
      : null;
    return {
      update, resetViewport, releaseTransient,
      getOrientation: () => orientation,
      getZoom: () => vp.k,
      getAutoFitK: () => vp.autoFitK,
      isUserControlled: () => vp.userControlled,
      getScaleMetrics: () => layout.scaleMetrics || optionCScaleMetrics(containerW, viewH),
      getPerfStats: () => ({
        ...stats,
        mountedNodes: nodeEls.size,
        mountedEdges: edgeEls.size,
        totalNodes: viewModel.nodes.length,
        totalEdges: viewModel.edges.length,
        isVirtualized, useProxyLod, useCanvasScene,
        canvasStats: canvasHost.getStats(), layoutCacheSize: layoutCache.size,
        sharedDefsCount: sharedDefs.cache.size, overlayActive: overlay.isActive(),
      }),
      clearManualOrientation() {
        if (manualOrientation !== null) {
          manualOrientation = null;
          vp.userControlled = false;
        }
      },
      setOrientation(next) {
        cancelPendingWheel();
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
        if (destroyed) return;
        if (opts.clearManualOrientation) manualOrientation = null;
        if (opts.resetViewport) vp.userControlled = false;
        if (isOccluded()) { if (rawModel) transientReleased = true; return; }
        ensureLivingGrid();
        livingGrid.resize();
        if (!rawModel) return;
        measureViewport();
        commit(rawModel);
      },
      setSelectedKey(k) {
        if (destroyed) return;
        const prevSel = selectedKey;
        selectedKey = k || null;
        if (rawModel) rawModel.selectedKey = selectedKey;
        if (isOccluded()) { if (rawModel) transientReleased = true; return; }
        if (prevSel !== selectedKey && (isVirtualized || useCanvasScene)) { syncVirtualWindow({ force: true }); return; }
        applyHighlights();
        syncRovingTabindex();
        if (prevSel !== selectedKey && nodeEls.size > GYRO_MAX_ACTIVE) patchStates(false);
        else if (prevSel !== selectedKey) overlay.scheduleTick();
      },
      setPointedKey(k) {
        if (destroyed) return;
        const next = k ? String(k) : null;
        if (next === pointedKey) return;
        const prev = pointedKey;
        pointedKey = next;
        if (prev) {
          const prevEl = nodeEls.get(prev);
          if (prevEl) {
            prevEl.classList?.remove?.('is-pointed');
            if (prevEl._refs) prevEl._refs.hiSig = '';
          }
        }
        if (next) {
          const nextEl = nodeEls.get(next);
          if (nextEl) {
            nextEl.classList?.add?.('is-pointed');
            if (nextEl._refs) nextEl._refs.hiSig = '';
          }
        }
        lastHighlightSig = '';
        if (useCanvasScene && !isOccluded()) syncVirtualWindow({ force: true });
      },
      resize() {
        rectDirty = true;
        cachedVpRect = null;
        cachedApplyVpRect = null;
        if (destroyed || isOccluded()) return;
        ensureLivingGrid();
        livingGrid.resize();
        if (!rawModel) return;
        const { w, h } = surfaceSize();
        if (w <= 10 || h <= 10) return;
        if (transientReleased) { transientReleased = false; commit(rawModel); return; }
        const scaleChanged = readUIScalePref() !== lastUiScale;
        const [wc, hc] = [Math.abs(w - containerW) >= 4, Math.abs(h - viewH) >= 4];
        if (!wc && !hc && !scaleChanged) return;
        if (!wc && !scaleChanged) {
          viewH = h;
          vp.autoFitK = computeAutoFitK();
          if (!vp.userControlled) vp.k = vp.autoFitK;
          applyTransform(true);
          if (isVirtualized || useCanvasScene) scheduleVirtualSync();
          syncBackdropGraph({ orientation, zoom: vp.k, nodes: viewModel.nodes, pos: layout.pos });
          return renderControls();
        }
        commit(rawModel);
      },
      focusNode(key) {
        if (destroyed || isOccluded()) return;
        if (!findNode(key) && rawModel) {
          const holder = viewModel.nodes.find((c) => c.shape === 'cluster' && (c.children || []).includes(key));
          if (holder) { expandedClusters.add(holder.key); commit(rawModel); }
        }
        const box = layout.pos.get(key);
        if (!box) return;
        if (useCanvasScene) focusedKey = key;
        centerOnBox(box, true);
        if (isVirtualized || useCanvasScene) syncVirtualWindow({ force: true });
        renderControls();
      },
      clearLayers,
      destroy() {
        if (destroyed) return;
        destroyed = true;
        cancelPendingWheel();
        unsubVis?.();
        unsubDetail?.();
        try { applyRo?.disconnect?.(); } catch (_) {}
        applyRo = null;
        cancelCoalesce();
        if (suppressClickTimer) { clearTimeout(suppressClickTimer); suppressClickTimer = null; }
        if (wheelInteractingTimer) { clearTimeout(wheelInteractingTimer); wheelInteractingTimer = null; }
        cachedVpRect = null;
        cachedApplyVpRect = null;
        cachedApplyRects = null;
        viewport.removeAttribute?.('data-interacting');
        if (virtRaf && typeof root.cancelAnimationFrame === 'function') { root.cancelAnimationFrame(virtRaf); virtRaf = 0; }
        if (syncingScrollRaf && typeof root.cancelAnimationFrame === 'function') { root.cancelAnimationFrame(syncingScrollRaf); syncingScrollRaf = 0; }
        viewport.removeEventListener?.('scroll', onScroll);
        viewport.removeEventListener?.('pointerdown', onPointerDown);
        viewport.removeEventListener?.('pointermove', onPointerMove);
        viewport.removeEventListener?.('pointerup', endDrag);
        viewport.removeEventListener?.('pointercancel', endDrag);
        viewport.removeEventListener?.('pointerleave', onVpPointerLeave);
        viewport.removeEventListener?.('wheel', onWheel);
        controlsEl?.removeEventListener?.('click', onControlsClick);
        svg.removeEventListener?.('click', onSvgClick);
        svg.removeEventListener?.('dblclick', onSvgDblClick);
        cancelTipOpen();
        cancelTipHide();
        hoverChainKey = '';
        focusChainKey = '';
        pointedKey = null;
        hoveredNodeKey = '';
        notifyCardLink(true);
        activeChainResult = null;
        svg.removeEventListener?.('pointerover', onSvgPointerOver);
        svg.removeEventListener?.('pointerleave', onSvgPointerLeave);
        svg.removeEventListener?.('focusin', onSvgFocusIn);
        svg.removeEventListener?.('focusout', onSvgFocusOut);
        svg.removeEventListener?.('keydown', onSvgKeyDown);
        clearLayers();
        if (tipEl) {
          gyroUnregisterSubtree(tipEl);
          tipEl.removeEventListener?.('pointerenter', onTipPointerEnter);
          tipEl.removeEventListener?.('pointerleave', onTipPointerLeave);
          removeEl(tipEl);
          tipEl = null;
        }
        overlay.clear(true);
        clearSharedDefs();
        clearDockPages();
        canvasHost.destroy();
        useCanvasScene = false;
        mountedCanvasKeys = EMPTY_SET;
        lastBackdropGraph = null;
        layoutCache.clear();
        expandedClusters.clear();
        prevBuckets.clear();
        nodeByKey.clear();
        edgeByKey.clear();
        adjUp.clear();
        adjDown.clear();
        layerIndexByKey.clear();
        spatialIndex = null;
        rawModel = null;
        viewModel = { nodes: [], edges: [] };
        layout = { layers: [], pos: new Map(), contentW: 0, contentH: 0 };
        legendItems = [];
        lastLegendSig = null;
        lastControlsSig = null;
        lastTransformSig = '';
        activeLayoutKey = '';
        isVirtualized = false;
        livingGrid.destroy?.();
        svg.innerHTML = '';
        gyroPrune();
      },
    };
  }
  const getLivingAsciiAtlas = (...args) => (typeof G.getLivingAsciiAtlas === 'function' ? G.getLivingAsciiAtlas(...args) : null);
  const getGraphBgTexture = () => (typeof G.getGraphBgTexture === 'function' ? G.getGraphBgTexture() : normalizeGraphBgTexture(G.currentGraphBgTexture));
  const setGraphBgTexture = (tex, opts) => {
    if (typeof G.setGraphBgTexture === 'function') return G.setGraphBgTexture(tex, opts);
    G.currentGraphBgTexture = normalizeGraphBgTexture(tex);
    return G.currentGraphBgTexture;
  };
  N.graph = {
    ...(N.graph || {}),
    createGraphController, createNodeElement, patchNodeElement,
    extractTaskDeps, computeTaskRecoveryLineage, populateModelBadge, humanizeTaskTitle,
    optionCScaleMetrics, computeLayout, denseCardMetrics,
    isPlanDetailOpen: G.isPlanDetailOpen, subscribeDetail: G.subscribeDetail,
    getLivingAsciiAtlas, normalizeGraphBgTexture, getGraphBgTexture, setGraphBgTexture,
  };
})(window);
