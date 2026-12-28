(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { trim, sentenceCase, formatStatusLabel } = N.fmt;
  const G = N._graphInternals;
  const {
    addSpecs, addSvg, addTip, clearEl, glyphIdForNode, gyroUnregisterSubtree, isGhostBucket, mkPill,
    populateGlyphHost, populateModelBadge, setAttrs, showEl, svgEl, tx,
    DOCK, DOCK_PROG_COLORS, clampNum, dockProgressSegments, getDockProgressStyle,
    humanizeTaskTitle, lerpNum,
  } = G;
  let dockClipSeq = 0;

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
    running: '#c097ff',
    waiting: '#a3afc7',
    review: '#ffcf4b',
    ok: '#42ffc0',
    blocked: '#ff9c42',
    needs_input: '#ff9551',
    input: '#ff9551',
    failed: '#ff536d',
    waiting_hold: '#aab8d6',
    recovering: '#31f6e1',
    recover: '#31f6e1',
    sealed: '#df95ff',
    pending: '#64748b',
    superseded: '#397c78',
    skipped: '#64748b',
    cancelled: '#64748b',
    bypassed: '#64748b',
  });
  const ACTIVITY_DOT_COLORS = Object.freeze({
    running: '#c097ff',
    waiting: '#a3afc7',
    review: '#ffcf4b',
    ok: '#42ffc0',
    blocked: '#ff9c42',
    needs_input: '#ff9551',
    input: '#ff9551',
    waiting_hold: '#aab8d6',
    recovering: '#31f6e1',
    recover: '#31f6e1',
    failed: '#ff536d',
    sealed: '#df95ff',
    superseded: '#397c78',
    pending: '#64748b',
    skipped: '#64748b',
    cancelled: '#64748b',
    bypassed: '#64748b',
  });
  function wrapTitleTwoLines(raw, maxLine1, maxLine2) {
    const text = String(raw || '').replace(/\s+/g, ' ').trim();
    const m1 = Math.max(4, maxLine1 || 4);
    const m2 = Math.max(4, maxLine2 || m1);
    if (!text || text.length <= m1) return [text];
    const words = text.split(' ');
    let line1 = '';
    let idx = 0;
    while (idx < words.length) {
      const w = words[idx];
      const cand = line1 ? `${line1} ${w}` : w;
      if (cand.length <= m1) { line1 = cand; idx += 1; }
      else break;
    }
    if (!line1) {
      line1 = text.slice(0, m1);
      const rest = text.slice(m1).trim();
      return rest ? [line1, trim(rest, m2)] : [line1];
    }
    const rest = words.slice(idx).join(' ').trim();
    return rest ? [line1, trim(rest, m2)] : [line1];
  }
  function applyWrappedTitle(titleEl, refs, raw, x, dm, maxLine1, maxLine2) {
    const lines = wrapTitleTwoLines(raw, maxLine1, maxLine2);
    const isTwo = lines.length > 1;
    const y = isTwo ? Math.round(lerpNum(22, 26, dm.hT)) : Math.round(lerpNum(27, 32, dm.hT));
    const lineH = Number(lerpNum(14.5, 16.5, dm.hT).toFixed(1));
    const sig = `${x}|${y}|${lineH}|${lines.join('\n')}`;
    if (refs.titleWrapSig === sig) return;
    refs.titleWrapSig = sig;
    titleEl.setAttribute('x', String(x));
    titleEl.setAttribute('y', String(y));
    if (!isTwo) {
      if (titleEl.children && titleEl.children.length) clearEl(titleEl);
      if (titleEl.textContent !== lines[0]) titleEl.textContent = lines[0];
      return;
    }
    clearEl(titleEl);
    titleEl.textContent = '';
    addSvg(titleEl, 'tspan', { class: 'node-title-line', x: String(x), dy: '0' }, lines[0]);
    addSvg(titleEl, 'tspan', { class: 'node-title-line', x: String(x), dy: String(lineH) }, lines[1]);
  }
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
  function nodeCrownSegments(node, effectiveBucket, wit, visualState) {
    if (isGhostBucket(effectiveBucket) || effectiveBucket === 'pending') return ['pending'];
    if (effectiveBucket === 'waiting_hold') return ['waiting_hold'];
    if (visualState === 'recovering') return ['recovering'];
    if (visualState === 'needs_input') return ['needs_input'];
    if (effectiveBucket === 'running' && !wit.inReview && wit.dissent === 0) return ['running'];
    if (wit.tot > 0 && (effectiveBucket === 'ok' || wit.inReview || wit.dissent > 0 || effectiveBucket === 'blocked' || effectiveBucket === 'failed')) {
      const segs = [];
      for (let i = 0; i < wit.tot; i += 1) {
        if (i < wit.ok) segs.push('ok');
        else if (i < wit.ok + wit.dissent) segs.push('failed');
        else if (wit.inReview) segs.push('review');
        else segs.push('blocked');
      }
      return segs;
    }
    if (visualState === 'review') return ['review'];
    return [effectiveBucket];
  }
  function cleanDefKey(val) {
    return String(val || '').replace(/[^a-zA-Z0-9_-]/g, '_');
  }
  function ensureSharedDef(sharedDefs, key, tagName, attrs, buildFn) {
    if (!sharedDefs?.rootDefs) return null;
    if (sharedDefs.cache.has(key)) return sharedDefs.cache.get(key);
    const id = `${sharedDefs.prefix}-${key}`;
    const el = addSvg(sharedDefs.rootDefs, tagName, { ...attrs, id });
    if (buildFn) buildFn(el);
    sharedDefs.cache.set(key, id);
    return id;
  }
  function ensureSharedClip(sharedDefs, w, h, rx, fallbackParent, fallbackId) {
    if (sharedDefs?.rootDefs) {
      return ensureSharedDef(sharedDefs, `clip-${w}x${h}-${rx}`, 'clipPath', {}, (cp) => {
        addSvg(cp, 'rect', { width: w, height: h, rx });
      });
    }
    const cp = addSvg(fallbackParent, 'clipPath', { id: fallbackId });
    addSvg(cp, 'rect', { width: w, height: h, rx });
    return fallbackId;
  }
  function resolveDef(sharedDefs, ensureDefs, localId, key, tagName, attrs, buildFn) {
    if (sharedDefs?.rootDefs) return ensureSharedDef(sharedDefs, key, tagName, attrs, buildFn);
    const el = addSvg(ensureDefs(), tagName, { ...attrs, id: localId });
    if (buildFn) buildFn(el);
    return localId;
  }
  function renderNodeCrownBar(crownHost, segs, boxW, elHex, skin, idSeed, sharedDefs) {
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
      const hex = elHex || '#c097ff';
      runGradId = resolveDef(sharedDefs, ensureDefs, `${idSeed}-crun`, `crun-${cleanDefKey(hex)}`, 'linearGradient',
        { x1: '0%', y1: '0%', x2: '100%', y2: '0%' }, (g) => {
          addSvg(g, 'stop', { offset: '0%', 'stop-color': '#7b58b8' });
          addSvg(g, 'stop', { offset: '62%', 'stop-color': '#c097ff' });
          addSvg(g, 'stop', { offset: '100%', 'stop-color': hex });
        });
    }
    if (hasOk && !isEq) {
      const hex = elHex || '#42ffc0';
      okGradId = resolveDef(sharedDefs, ensureDefs, `${idSeed}-cok`, `cok-${cleanDefKey(hex)}`, 'linearGradient',
        { x1: '0%', y1: '0%', x2: '100%', y2: '0%' }, (g) => {
          addSvg(g, 'stop', { offset: '0%', 'stop-color': '#42ffc0' });
          addSvg(g, 'stop', { offset: '100%', 'stop-color': hex });
        });
    }
    if ((isHatch || isStudio) && hasRun) {
      hatchPatId = resolveDef(sharedDefs, ensureDefs, `${idSeed}-chat`, `chat-${isStudio ? 'st' : 'ht'}`, 'pattern', {
        class: 'node-crown-hatch-pat', width: 8, height: 8,
        patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)',
      }, (pat) => {
        addSvg(pat, 'rect', { width: 8, height: 8, fill: isStudio ? '#6648a8' : '#7b58b8' });
        addSvg(pat, 'rect', { width: 4, height: 8, fill: isStudio ? '#9e7ce8' : '#c097ff' });
      });
    }
    if (isCharge && hasRun) {
      chargeGradId = resolveDef(sharedDefs, ensureDefs, `${idSeed}-cchg`, 'cchg', 'linearGradient',
        { x1: '0%', y1: '0%', x2: '100%', y2: '0%' }, (g) => {
          addSvg(g, 'stop', { offset: '0%', 'stop-color': '#c097ff' });
          addSvg(g, 'stop', { offset: '100%', 'stop-color': '#e5d4ff' });
        });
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
            fill: chargeGradId ? `url(#${chargeGradId})` : '#c097ff',
          });
        }
      }
    });
    return crownH;
  }
  function denseCardMetrics(box) {
    const h = box?.h || 114;
    const hT = clampNum(0, (h - 114) / 24, 1);
    const wideInfo = Boolean(box?.wideInfo);
    const padX = Math.round(lerpNum(14, 16, hT));
    const titleFont = Number(lerpNum(14, 14.5, hT).toFixed(2));
    const metaFont = Number(lerpNum(12, 12.5, hT).toFixed(2));
    const iconSize = Math.round(lerpNum(32, 36, hT));
    const titleY = Math.round(lerpNum(27, 32, hT));
    const subY = Math.round(lerpNum(50, 59, hT));
    const row2PillY = subY - 13;
    const workerY = Math.round(lerpNum(69, 82, hT));
    const row3PillY = workerY - 13;
    const meterY = Math.round(lerpNum(77, 94, hT));
    const meterH = 4;
    const shelfY = Math.round(lerpNum(85, 104, hT));
    const footerLineY = shelfY;
    const footerY = Math.round(lerpNum(103, 125, hT));
    const pillH = metaFont >= 12.3 ? 19 : 18;
    const pillTextY = metaFont >= 12.3 ? 13.5 : 13;
    const retryPillY = footerY - 13;
    const iconTopY = Math.round(lerpNum(12, 15, hT));
    const iconTopYSmall = Math.round(lerpNum(15, 18, hT));
    const hopXOff = Math.round((iconSize + 24) / 2) + 10;
    const hopTopY = iconTopY + Math.round((iconSize - 24) / 2);
    const subBadgeY = Math.round(lerpNum(14, 17, hT));
    return {
      hT, wideInfo, padX, titleFont, metaFont, iconSize,
      titleY, subY, row2PillY, workerY, row3PillY, meterY, meterH, shelfY,
      footerLineY, footerY, pillH, pillTextY,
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
  function applyPillMetrics(bg, txt, dm) {
    if (!dm) return;
    if (bg) bg.setAttribute('height', String(dm.pillH));
    if (txt) {
      txt.setAttribute('y', String(dm.pillTextY));
      setSvgFontSize(txt, dm.metaFont);
    }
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
    if (refs.workerEl) {
      setAttrs(refs.workerEl, { x: dm.padX, y: dm.workerY });
      setSvgFontSize(refs.workerEl, dm.metaFont);
    }
    if (refs.shelfEl) {
      setAttrs(refs.shelfEl, { x: 0, y: dm.shelfY, width: box.w, height: Math.max(20, box.h - dm.shelfY) });
    }
    if (refs.meterTrackEl) {
      setAttrs(refs.meterTrackEl, { x: dm.padX, y: dm.meterY, width: Math.max(8, box.w - 2 * dm.padX), height: dm.meterH });
    }
    if (refs.meterFillEl) {
      setAttrs(refs.meterFillEl, { x: dm.padX, y: dm.meterY, height: dm.meterH });
    }
    if (refs.footerLineEl) {
      setAttrs(refs.footerLineEl, { x1: 0, y1: dm.footerLineY, x2: box.w, y2: dm.footerLineY });
    }
    if (refs.footerTokEl) {
      setAttrs(refs.footerTokEl, { x: dm.padX, y: dm.footerY });
      setSvgFontSize(refs.footerTokEl, dm.metaFont);
    }
    if (refs.footerMetaEl) {
      refs.footerMetaEl.setAttribute('y', String(dm.footerY));
      setSvgFontSize(refs.footerMetaEl, dm.metaFont);
    }
    applyPillMetrics(refs.hostBg, refs.hostTxt, dm);
    applyPillMetrics(refs.retryBg, refs.retryTxt, dm);
    applyPillMetrics(refs.statusBg, refs.statusTxt, dm);
    if (refs.hopEl) refs.hopEl.setAttribute('transform', tx(box.w - dm.hopXOff, dm.hopTopY));
    return dm;
  }
  function populateWitnessBadge(host, wit, effectiveBucket, rightX, baselineY, metaFont) {
    clearEl(host);
    if (!wit || (wit.dissent === 0 && effectiveBucket !== 'failed' && effectiveBucket !== 'ok' && !wit.inReview)) {
      host.style.display = 'none';
      return 0;
    }
    if (wit.dissent > 0 || effectiveBucket === 'failed') {
      const isDis = wit.dissent > 0;
      const lbl = isDis ? 'Dissent' : 'Failed';
      const w = isDis ? (metaFont >= 12.3 ? 58 : 54) : (metaFont >= 12.3 ? 54 : 50);
      const gx = Math.round(rightX - w);
      setAttrs(host, { class: `node-wit-badge ${isDis ? 'is-dissent' : 'is-failed'}`, transform: tx(gx, baselineY - 12) });
      addTip(host, isDis ? `Witness dissent (${wit.ok}/${wit.tot} approved, ${wit.dissent} dissented)` : 'Task failed');
      addSvg(host, 'path', { class: 'node-wit-x', d: 'M1.5 3.5L7.5 9.5M7.5 3.5L1.5 9.5' });
      const dTxt = addSvg(host, 'text', { class: `node-wit-text ${isDis ? 'is-dissent' : 'is-failed'}`, x: 11.5, y: 11.5 }, lbl);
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
    const w = Math.max(46, Math.round(frac.length * (metaFont >= 12.3 ? 7.8 : 7.4) + 25));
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

  function ensureGhostRing(el, refs) {
    if (refs.ghostRingEl) return refs.ghostRingEl;
    const g = (refs.ghostRingEl = addSvg(el, 'g', {
      class: 'node-ghost-ring', 'data-ring-kind': 'cancelled', 'aria-hidden': 'true',
      transform: tx(refs.leftPad || 12, refs.isDense ? 17 : 14), style: 'display:none',
    }));
    refs.ghostRingCircle = addSvg(g, 'circle', { class: 'node-ghost-ring-circle', cx: 12, cy: 12, r: 10.5 });
    refs.ghostRingMark = addSvg(g, 'path', { class: 'node-ghost-ring-mark', d: GHOST_RING_X_PATH });
    return g;
  }
  function ensureNamedPill(el, refs, dm, key, cls, w, rx, tCls, txOff, withTip) {
    if (refs[`${key}PillEl`]) return refs[`${key}PillEl`];
    const p = mkPill(el, cls, '', w, 18, rx, tCls, txOff, 13);
    refs[`${key}PillEl`] = p.g;
    refs[`${key}Bg`] = p.bg;
    refs[`${key}Txt`] = p.txt;
    if (withTip) refs[`${key}Tip`] = p.tip;
    applyPillMetrics(p.bg, p.txt, dm);
    return p.g;
  }
  const ensureHostPill = (el, refs, dm) => ensureNamedPill(el, refs, dm, 'host', 'node-host-pill', 48, 5, 'node-host-text', 6, true);
  const ensureRetryPill = (el, refs, dm) => ensureNamedPill(el, refs, dm, 'retry', 'node-retry-pill', 28, 4, 'node-retry-text', 6, false);
  const ensureStatusPill = (el, refs, dm) => ensureNamedPill(el, refs, dm, 'status', 'node-status-pill', 64, 9, 'node-status-text', 7, true);
  function ensureSubBadge(el, refs) {
    if (refs.subBadgeEl) return refs.subBadgeEl;
    const p = mkPill(el, 'node-subswarm-badge', 'Open child swarm', 48, 18, 9, 'subswarm-badge-text', 7, 13,
      { role: 'button', tabindex: '-1', 'data-subswarm-id': '' });
    setAttrs(p.bg, { class: 'subswarm-badge-bg' });
    Object.assign(refs, { subBadgeEl: p.g, subBadgeBg: p.bg, subBadgeTxt: p.txt });
    return p.g;
  }
  function ensureActivityDot(el, refs) {
    if (refs.actDotEl) return refs.actDotEl;
    const g = (refs.actDotEl = addSvg(el, 'g', {
      class: 'node-activity-dot-wrap', 'aria-hidden': 'true', style: 'display:none',
    }));
    refs.actHaloEl = addSvg(g, 'circle', { class: 'node-activity-halo', cx: 0, cy: 0, r: 3 });
    refs.actCoreEl = addSvg(g, 'circle', { class: 'node-activity-dot', cx: 0, cy: 0, r: 3 });
    return g;
  }
  const ensureWitBadge = (el, refs) => (refs.witBadgeEl ||= addSvg(el, 'g', { class: 'node-wit-badge', style: 'display:none' }));
  const ensureTokenEl = (el, refs) => (refs.tokenEl ||= addSvg(el, 'text', { class: 'node-token', x: refs.boxW - 10, y: 23, 'text-anchor': 'end', style: 'display:none' }));
  function makeGyroEvictHandler(refs, nodeKey, badge, iconSize) {
    const snap = badge ? {
      sig: badge.sig, kind: badge.kind, pack: badge.pack, key: badge.key, tone: badge.tone,
      isNext: Boolean(badge.isNext), provider: badge.provider || '', effort: badge.effort || '', baseName: badge.baseName || '',
      text: badge.text, fullLabel: badge.fullLabel, symbol: badge.symbol, atomicNum: badge.atomicNum,
    } : null;
    return () => {
      refs.hasGyro = false;
      refs.overlayBadge = null;
      refs.modelBadgeSig = '';
      refs.stateSig = '';
      if (snap && refs.modelPillEl?.isConnected && refs.modelPillEl._gyroCanvas === null) {
        populateModelBadge(refs.modelPillEl, snap, { variant: 'node', seed: nodeKey, size: iconSize, allowGyro: false, suppressNativeTip: true, onGyroEvict: null });
      }
    };
  }

  function createNodeElement(node, box, markerPrefix, sharedDefs) {
    const isDense = node.shape === 'rect' && Boolean(node.dense);
    const g = svgEl('g', {
      class: isDense ? 'g-node is-dense' : 'g-node', role: 'button', tabindex: '-1', 'aria-pressed': 'false',
      'data-lod': 'full', 'data-node-key': node.key, 'data-kind': node.kind, 'data-id': node.id, transform: tx(box.x, box.y),
    });
    const tip = addTip(g, '');
    let [cp, stackEl, bgEl, accentEl, clusterRailEl, echoEl, clipBodyEl] = [null, null, null, null, null, null, null];
    let [topWashEl, mistEl, crownEl, mistStop0, topStop0, shelfEl, meterTrackEl, meterFillEl] = [null, null, null, null, null, null, null, null];
    const safeKey = node.key.replace(/[^a-zA-Z0-9_-]/g, '_');
    const idSeed = `${markerPrefix}-n-${safeKey}`;
    if (node.shape === 'cluster') {
      let cClipId = `${idSeed}-cclip`;
      if (sharedDefs?.rootDefs) {
        cClipId = ensureSharedClip(sharedDefs, box.w, box.h, 10, null, '');
      } else {
        const cDefs = addSvg(g, 'defs', {});
        cp = addSvg(cDefs, 'clipPath', { id: cClipId });
        addSvg(cp, 'rect', { width: box.w, height: box.h, rx: 10 });
      }
      stackEl = addSvg(g, 'rect', { class: 'node-stack', x: 5, y: 5, width: Math.max(20, box.w - 10), height: box.h, rx: 10 });
      bgEl = addSvg(g, 'rect', { class: 'node-bg', width: box.w, height: box.h, rx: 10 });
      clipBodyEl = addSvg(g, 'g', { class: 'node-clip-body', 'clip-path': `url(#${cClipId})` });
      clusterRailEl = addSvg(clipBodyEl, 'rect', { class: 'node-cluster-rail', x: 0, y: 0, width: 5, height: box.h });
      echoEl = addSvg(g, 'rect', { class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 12 });
    } else if (node.shape === 'hex') {
      bgEl = addSvg(g, 'polygon', { class: 'node-bg', points: hexPoints(box.w, box.h, 0) });
      echoEl = addSvg(g, 'polygon', { class: 'node-echo', points: hexPoints(box.w, box.h, -2) });
    } else if (isDense) {
      let clipId = `${idSeed}-clip`;
      let mistGradId = '';
      let topGradId = '';
      if (sharedDefs?.rootDefs) {
        clipId = ensureSharedClip(sharedDefs, box.w, box.h, 10, null, '');
      } else {
        mistGradId = `${idSeed}-mist`;
        topGradId = `${idSeed}-twash`;
        const defs = addSvg(g, 'defs', {});
        cp = addSvg(defs, 'clipPath', { id: clipId });
        addSvg(cp, 'rect', { width: box.w, height: box.h, rx: 10 });
        const mg = addSvg(defs, 'radialGradient', { id: mistGradId, cx: '94%', cy: '30%', r: '64%' });
        mistStop0 = addSvg(mg, 'stop', { offset: '0%', 'stop-color': '#ff9c42', 'stop-opacity': '0.24' });
        addSvg(mg, 'stop', { offset: '74%', 'stop-color': '#ff9c42', 'stop-opacity': '0' });
        const tg = addSvg(defs, 'linearGradient', { id: topGradId, x1: '0%', y1: '0%', x2: '0%', y2: '100%' });
        topStop0 = addSvg(tg, 'stop', { offset: '0%', 'stop-color': '#c097ff', 'stop-opacity': '0.12' });
        addSvg(tg, 'stop', { offset: '48%', 'stop-color': '#c097ff', 'stop-opacity': '0' });
      }

      bgEl = addSvg(g, 'rect', { class: 'node-bg', width: box.w, height: box.h, rx: 10 });
      clipBodyEl = addSvg(g, 'g', { class: 'node-clip-body', 'clip-path': `url(#${clipId})` });
      topWashEl = addSvg(clipBodyEl, 'rect', { class: 'node-top-wash', x: 0, y: 0, width: box.w, height: box.h, ...(topGradId ? { fill: `url(#${topGradId})` } : {}) });
      mistEl = addSvg(clipBodyEl, 'rect', { class: 'node-mist', x: 0, y: 0, width: box.w, height: box.h, ...(mistGradId ? { fill: `url(#${mistGradId})` } : {}) });
      shelfEl = addSvg(clipBodyEl, 'rect', { class: 'node-shelf', x: 0, y: 85, width: box.w, height: Math.max(20, box.h - 85) });
      meterTrackEl = addSvg(clipBodyEl, 'rect', { class: 'node-meter-track', x: 14, y: 77, width: Math.max(8, box.w - 28), height: 4, rx: 2 });
      meterFillEl = addSvg(clipBodyEl, 'rect', { class: 'node-meter-fill', x: 14, y: 77, width: 0, height: 4, rx: 2 });
      accentEl = addSvg(clipBodyEl, 'rect', { class: 'node-accent', x: 0, y: 6, width: 3, height: Math.max(10, box.h - 6), fill: '#c097ff' });
      crownEl = addSvg(clipBodyEl, 'g', { class: 'node-crown' });
      echoEl = addSvg(g, 'rect', { class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 12 });
    } else {
      let clipId = `${markerPrefix}-clip-${safeKey}`;
      if (sharedDefs?.rootDefs) {
        clipId = ensureSharedClip(sharedDefs, box.w, box.h, 7, null, '');
      } else {
        cp = addSvg(g, 'clipPath', { id: clipId });
        addSvg(cp, 'rect', { width: box.w, height: box.h, rx: 7 });
      }
      bgEl = addSvg(g, 'rect', { class: 'node-bg', width: box.w, height: box.h, rx: 7 });
      accentEl = addSvg(g, 'rect', { class: 'node-accent', x: 0, y: 0, width: 3, height: box.h, 'clip-path': `url(#${clipId})` });
      echoEl = addSvg(g, 'rect', { class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 9 });
    }
    const leftPad = node.shape === 'hex' ? 17 : (node.shape === 'cluster' ? 16 : (isDense ? 14 : 12));
    const textX = (isDense || node.shape === 'cluster') ? leftPad : (leftPad + 18);
    const refs = {
      isDense, shape: node.shape, leftPad, idSeed, tip, bgEl, stackEl, accentEl, clusterRailEl, clipBodyEl,
      sharedDefs: sharedDefs || null,
      topWashEl, mistEl, crownEl, mistStop0, topStop0, shelfEl, meterTrackEl, meterFillEl,
      clipRectEl: (!sharedDefs?.rootDefs && cp) ? cp.firstChild : null, echoEl,
      glyphHost: addSvg(g, 'g', {
        class: 'node-glyph',
        transform: tx(leftPad, node.shape === 'cluster' ? 14 : (isDense ? 40 : 13)),
        ...((isDense || node.shape === 'cluster') ? { style: 'display:none' } : {}),
      }),
      titleEl: addSvg(g, 'text', { class: 'node-title', x: textX, y: node.shape === 'cluster' ? Math.round(box.h * 0.43) : (isDense ? 27 : 23) }),
      subEl: addSvg(g, 'text', { class: 'node-sub', x: textX, y: node.shape === 'cluster' ? Math.round(box.h * 0.75) : (isDense ? 50 : 41) }),
      boxX: box.x, boxY: box.y, boxW: box.w, boxH: box.h,
      textW: box.w - textX - (node.shape === 'hex' ? 14 : 11),
      isProxy: false, lod: 'full', stateSig: '', hiSig: '0|0', tabIndex: '-1', hasGyro: false,
      overlayBadge: null, overlayX: 0, overlayY: 0, overlayPrio: 0,
      witBadgeSig: '', witBadgeW: 0, metaSig: '', titleWrapSig: '', actDotSig: '', meterSig: '',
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
      refs.modelPillEl = addSvg(g, 'g', { class: 'node-model-pill', style: 'display:none' });
      if (isDense) {
        refs.workerEl = addSvg(g, 'text', { class: 'node-worker-text', x: 14, y: 69 });
        refs.footerLineEl = addSvg(g, 'line', { class: 'node-footer-line', x1: 0, y1: 85, x2: box.w, y2: 85 });
        refs.footerTokEl = addSvg(g, 'text', { class: 'node-footer-tok', x: 14, y: 103 });
        refs.footerMetaEl = addSvg(g, 'text', { class: 'node-footer-meta', x: box.w - 14, y: 103, 'text-anchor': 'end' });
      }
      refs.hopEl = addSvg(g, 'g', {
        class: 'node-hop', role: 'button', tabindex: '-1', 'data-hop-conv': '', transform: tx(box.w - (isDense ? 36 : 29), isDense ? 16 : 5), style: 'display:none',
      });
      addTip(refs.hopEl, 'Open chat');
      addSpecs(refs.hopEl, [['rect', { class: 'node-hop-bg', width: 24, height: 24, rx: 5 }],
        ['path', { class: 'node-hop-arrow', d: 'M8.5 15.5L15.5 8.5M10 8.5H15.5V14' }]]);
      if (isDense) applyDenseCardMetrics(refs, box);
    }
    g._refs = refs;
    return g;
  }

  function proxyNodeTitleMaxChars(w) {
    return Math.max(4, Math.min(22, Math.floor((Math.max(40, w) - 18) / 7.5)));
  }

  function createProxyNodeElement(node, box) {
    const isDense = node.shape === 'rect' && Boolean(node.dense);
    const rx = (isDense || node.shape === 'cluster') ? 10 : 7;
    const g = svgEl('g', {
      class: 'g-node is-proxy', role: 'button', tabindex: '-1', 'aria-pressed': 'false',
      'data-lod': 'proxy', 'data-node-key': node.key, 'data-kind': node.kind, 'data-id': node.id, transform: tx(box.x, box.y),
    });
    // Keep strictly <= 3 SVG primitive children (zero clipPath, canvas, or crown bar).
    const bgEl = addSvg(g, 'rect', { class: 'node-bg node-proxy-bg', width: box.w, height: box.h, rx });
    const stripeEl = addSvg(g, 'rect', { class: 'node-proxy-stripe', x: 0, y: 0, width: 4, height: box.h, rx: 2 });
    const titleEl = addSvg(g, 'text', { class: 'node-title node-proxy-title', x: 11, y: Math.round(box.h * 0.5 + 4) });
    g._refs = {
      isProxy: true, isDense, shape: node.shape, lod: 'proxy',
      bgEl, stripeEl, titleEl,
      boxX: box.x, boxY: box.y, boxW: box.w, boxH: box.h,
      stateSig: '', hiSig: '0|0', tabIndex: '-1', hasGyro: false,
    };
    return g;
  }

  function nodeStateSig(node, refs, resolvedBadge, skin, allowGyro, useSharedOverlay) {
    const b = resolvedBadge;
    const badgePart = b
      ? `${b.sig || ''}:${b.kind || ''}:${b.pack || ''}:${b.fullLabel || ''}:${b.text || ''}:${b.tone || ''}:${b.key || ''}:${b.provider || ''}:${b.effort || ''}:${b.symbol || ''}:${b.atomicNum || ''}`
      : '';
    const pips = node.witnessPips;
    let pipsPart = '';
    if (pips && pips.length) {
      for (let i = 0; i < pips.length; i++) pipsPart += (i ? ',' : '') + `${pips[i]?.name || ''}=${pips[i]?.state || ''}`;
    }
    return [
      refs.lod, node.bucket || '', node.status || '', node.accordType || '',
      node.title || '', node.subtitle || '', node.tooltip || '',
      node.activityText || '', node.whyText || '', node.subtitle || '', node.tooltip || '',
      node.assigneeLabel || '', node.modelQuotaText || '',
      node.modelTag || '', badgePart, pipsPart, skin || '',
      node.subSwarmId || '', node.subSwarmBadge || '', node.convId || '',
      node.alwaysShowHop ? 1 : 0, node.hopLabel || '',
      node.tokenLabel || '', node.statusPillLabel || '',
      node.hostTag || '', node.hostFull || '',
      node.isRetry ? 1 : 0, node.genLabel || '', node.durationLabel || '',
      node.needsInput ? 1 : 0, node.isRecovering ? 1 : 0,
      node.count ?? '', node.children?.length ?? '',
      refs.boxW, refs.boxH, refs.wideInfo ? 1 : 0, allowGyro ? 1 : 0, useSharedOverlay ? 1 : 0,
    ].join('\x1f');
  }

  function updateNodeGeometry(g, node, box) {
    const refs = g?._refs;
    if (!refs || !box || (
      refs.boxX === box.x && refs.boxY === box.y && refs.boxW === box.w && refs.boxH === box.h
      && (refs.isProxy || !refs.isDense || refs.wideInfo === Boolean(box.wideInfo))
    )) return;
    if (refs.boxX !== box.x || refs.boxY !== box.y) g.setAttribute('transform', tx(box.x, box.y));
    const sizeChanged = refs.boxW !== box.w || refs.boxH !== box.h
      || (!refs.isProxy && refs.isDense && refs.wideInfo !== Boolean(box.wideInfo));
    if (sizeChanged) {
      if (refs.isProxy) {
        setAttrs(refs.bgEl, { width: box.w, height: box.h });
        refs.stripeEl?.setAttribute('height', String(box.h));
        refs.titleEl?.setAttribute('y', String(Math.round(box.h * 0.5 + 4)));
      } else if (refs.shape === 'hex') {
        refs.bgEl?.setAttribute('points', hexPoints(box.w, box.h, 0));
        refs.echoEl?.setAttribute('points', hexPoints(box.w, box.h, -2));
      } else {
        setAttrs(refs.echoEl, { width: box.w + 4, height: box.h + 4 });
        if (refs.sharedDefs?.rootDefs) {
          const rx = (refs.shape === 'cluster' || refs.isDense) ? 10 : 7;
          const nextClipId = ensureSharedClip(refs.sharedDefs, box.w, box.h, rx, null, '');
          if (refs.shape === 'cluster' || refs.isDense) {
            refs.clipBodyEl?.setAttribute('clip-path', `url(#${nextClipId})`);
          } else {
            refs.accentEl?.setAttribute('clip-path', `url(#${nextClipId})`);
          }
        }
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
          refs.meterSig = '';
        } else {
          refs.accentEl?.setAttribute('height', String(box.h));
          refs.footerLineEl?.setAttribute('x2', String(box.w - 10));
          refs.footerMetaEl?.setAttribute('x', String(box.w - 10));
          refs.hopEl?.setAttribute('transform', tx(box.w - 29, 5));
          refs.tokenEl?.setAttribute('x', String(box.w - 10));
        }
      }
      if (!refs.isProxy && !refs.isDense) {
        const textX = refs.shape === 'cluster'
          ? (refs.leftPad || 16)
          : ((refs.leftPad || (refs.shape === 'hex' ? 17 : 12)) + 18);
        refs.textW = box.w - textX - (refs.shape === 'hex' ? 14 : 11);
      }
      refs.stateSig = '';
    }
    Object.assign(refs, { boxX: box.x, boxY: box.y, boxW: box.w, boxH: box.h });
  }

  function createEdgeElement(edge, geom, markerId) {
    const g = svgEl('g', { class: 'g-edge', 'data-edge-key': edge.key, 'data-edge-kind': edge.kind });
    const halo = addSvg(g, 'path', { class: 'edge-halo', d: geom.d });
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
    g._refs = { halo, path, lblGroup, lblBg, lblText, lblW, geomSig: `${geom.d}|${geom.lx},${geom.ly}`, srcDstSig: '', stateSig: '00000', hiSig: '0|0' };
    return g;
  }
  function updateEdgeGeometry(g, geom) {
    const refs = g?._refs;
    if (!refs || !geom) return;
    const sig = `${geom.d}|${geom.lx},${geom.ly}`;
    if (refs.geomSig === sig) return;
    refs.geomSig = sig;
    refs.halo?.setAttribute('d', geom.d);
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
    running: 'var(--active-fg)', waiting: 'var(--waiting-fg)', review: 'var(--review-fg)',
    ok: 'var(--ok-fg)', waiting_hold: 'var(--hold-fg)', blocked: 'var(--warn-fg)',
    needs_input: 'var(--input-fg)', recovering: 'var(--recover-fg)', failed: 'var(--err-fg)',
    superseded: 'var(--superseded-fg, var(--ink-muted))',
    skipped: 'var(--ink-muted)', cancelled: 'var(--ink-muted)', bypassed: 'var(--ink-muted)',
  };
  const branchMetaStr = (br, sep = ' · ') => `${br.title || br.swarmId} (${br.depthLabel || ''}) — ${br.statLabel || ''}`
    + `${br.tokenLabel ? `${sep}${br.tokenLabel} tok` : ''}`
    + `${br.durationLabel ? `${sep}${br.durationLabel}` : ''}${br.witnessSummary ? `${sep}${br.witnessSummary}` : ''}`;

  function renderDockProgressBar(g, br, drawerW, barY, sharedDefs) {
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
        fill: 'color-mix(in srgb, var(--surface-bg, #0c0d16) 68%, var(--surface-content, #10111c))',
        stroke: 'var(--line, #32344c)', 'stroke-width': 0.9,
      });
    }

    let hatchPatId = '';
    if (isHatch && segs.some((s) => s.bucket === 'running')) {
      hatchPatId = resolveDef(sharedDefs, ensureDefs, `dock-hatch-${++dockClipSeq}`, 'dhatch', 'pattern', {
        class: 'dock-prog-hatch-pat', width: 6, height: 6,
        patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)',
      }, (pat) => {
        addSvg(pat, 'rect', { width: 6, height: 6, fill: DOCK_PROG_COLORS.running });
        addSvg(pat, 'rect', { width: 3, height: 6, fill: '#e5d4ff' });
      });
    }

    let chargeGradId = '';
    if (isCharge && segs.some((s) => s.bucket === 'running')) {
      chargeGradId = resolveDef(sharedDefs, ensureDefs, `dock-charge-${++dockClipSeq}`, 'dchg', 'linearGradient',
        { x1: '0%', y1: '0%', x2: '100%', y2: '0%' }, (grad) => {
          addSvg(grad, 'stop', { offset: '0%', 'stop-color': DOCK_PROG_COLORS.running });
          addSvg(grad, 'stop', { offset: '100%', 'stop-color': '#e5d4ff' });
        });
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
            if (bi === 1) attrs.fill = '#e5d4ff';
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
        rectAttrs.fill = 'color-mix(in srgb, var(--stripe-active, #c097ff) 28%, transparent)';
        rectAttrs.stroke = DOCK_PROG_COLORS.running;
        rectAttrs['stroke-width'] = 0.85;
      } else if (isHatch && b === 'running' && hatchPatId) {
        rectAttrs.fill = `url(#${hatchPatId})`;
      } else if (isCharge && b === 'running') {
        rectAttrs.fill = 'color-mix(in srgb, var(--stripe-active, #c097ff) 20%, transparent)';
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
          class: 'dock-prog-ball', cx, cy: 4, r: Number(r.toFixed(2)), fill: '#ffffff',
          style: `--dock-ball-dx:${travel}px;animation-delay:${delay}`,
        });
      } else if (isCharge && b === 'running' && sw > 3) {
        const fillW = Math.max(1.5, Number(((sw - 1.6) * 0.68).toFixed(2)));
        addSvg(barG, 'rect', {
          class: 'dock-prog-charge-fill', x: Number((sx + 0.8).toFixed(2)), y: 2.2,
          width: fillW, height: 3.6, rx: 1,
          fill: chargeGradId ? `url(#${chargeGradId})` : '#c097ff',
          style: `animation-delay:${delay}`,
        });
      } else if (isStudio && b === 'running' && sw > 4) {
        addSvg(barG, 'rect', {
          class: 'dock-prog-sheen', x: Number((sx + 0.8).toFixed(2)), y: 2.4,
          width: Number(Math.max(2, sw * 0.42).toFixed(2)), height: 3.2, rx: 1.5,
          fill: '#e5d4ff', opacity: 0.55, style: `animation-delay:${delay}`,
        });
      }
    });
  }

  function formatDockTaskText(br, t, mRes, pipsRes, badgeKind, badgeText, badgeFull, badgeKey) {
    const rawName = String(t.name || t.title || '').trim();
    const displayTitle = t.title || humanizeTaskTitle(rawName);
    const dockGhost = isGhostBucket(t.bucket) || isGhostBucket(t.status);
    const dockHold = t.bucket === 'waiting_hold' || String(t.status || '').trim().toLowerCase() === 'waiting_hold';
    const pipsList = Array.isArray(t.witnessPips) ? t.witnessPips : [];
    const tMeta = [
      t.hostTag ? `Host: ${t.hostFull || t.hostTag} (Comlink)` : '', badgeFull ? `Model: ${badgeFull}` : '',
      t.durationLabel ? `Duration: ${t.durationLabel}` : '',
      t.genLabel ? `Gen: ${t.genLabel} (${t.isRetry ? 'retry ' : ''}attempt ${t.genLabel.slice(1)})` : '',
      t.tokenLabel ? `Tokens: ${t.tokenLabel}` : '',
    ].filter(Boolean).join(' · ');
    const tWit = pipsList.length ? `\nWitnesses: ${pipsList.map((p) => `@${p.name} (${p.state})`).join(', ')}` : '';
    const tipTitle = (displayTitle && rawName && displayTitle !== rawName) ? `${displayTitle} (${rawName})` : (rawName || displayTitle);
    const tipHead = t.subtitle ? `${tipTitle} — ${t.subtitle}` : tipTitle;
    const dockSub = t.subtitle || (dockHold ? 'On hold' : (dockGhost && formatStatusLabel ? formatStatusLabel(t.bucket || t.status) : ''));
    const metaCh = (t.durationLabel ? t.durationLabel.length + 3 : 0) + (t.genLabel ? t.genLabel.length : 0);
    const dLeft = Math.max(5, Math.floor((DOCK.TASK_W - 24 - metaCh * 6.5) / 7.0));
    const tkTxt = t.tokenLabel
      ? (t.hostTag && (t.tokenLabel.length + 3 + t.hostTag.length <= dLeft) ? `${t.tokenLabel} · ${t.hostTag}` : t.tokenLabel)
      : trim(t.hostTag || (badgeKind === 'pill' ? '' : badgeText || badgeKey), dLeft);
    return {
      rawName, displayTitle, dockGhost, dockHold, effBucket: dockHold ? 'waiting_hold' : (t.bucket || 'ok'), pipsList,
      tip: `${tipHead}${tMeta ? `\n${tMeta}` : ''}${tWit}\nClick to open ${br.title || br.swarmId || 'child swarm'}`,
      title: trim(displayTitle, Math.max(7, Math.floor((DOCK.TASK_W - 26 - mRes) / 7.0))),
      sub: trim(dockSub, Math.max(8, Math.floor((DOCK.TASK_W - 20 - pipsRes) / 6.7))),
      tkTxt, tokCls: t.hostTag && !t.tokenLabel ? 'dock-task-tok is-host' : 'dock-task-tok',
    };
  }

  function renderDockTaskCard(g, br, t, tx, bodyY, sharedDefs, patches) {
    const rawName = String(t.name || t.title || '').trim();
    const dockGhost = isGhostBucket(t.bucket) || isGhostBucket(t.status);
    const dockHold = t.bucket === 'waiting_hold' || String(t.status || '').trim().toLowerCase() === 'waiting_hold';
    const effBucket = dockHold ? 'waiting_hold' : (t.bucket || 'ok');
    const tg = addSvg(g, 'g', {
      class: `dock-task is-dense${dockGhost ? ' is-ghost' : ''}${dockHold ? ' is-hold' : ''}`, role: 'button', tabindex: '-1',
      'data-bucket': effBucket,
      'data-ghost': dockGhost ? 'true' : 'false',
      'data-subswarm-id': br.swarmId,
      ...(rawName ? { 'data-task-name': rawName } : {}),
      transform: `translate(${tx},${bodyY})`,
    });
    const badge = t.modelBadge || (t.modelTag ? N.fmt?.resolveModelBadge?.(t.modelTag, N.state?.models) : null);
    const badgeFull = badge?.fullLabel || t.modelTag || '';
    let mRes = 9;
    let mpDims = 0;
    const clipId = ensureSharedClip(sharedDefs, DOCK.TASK_W, DOCK.TASK_H, 7, tg, `dock-clip-${++dockClipSeq}`);
    addSpecs(tg, [
      ['rect', { class: 'dock-task-bg', width: DOCK.TASK_W, height: DOCK.TASK_H, rx: 7 }],
      ['rect', { class: 'dock-task-accent', x: 0, y: 0, width: 3.5, height: DOCK.TASK_H, 'clip-path': `url(#${clipId})` }],
    ]);
    const gHost = addSvg(tg, 'g', {
      class: 'dock-task-glyph', transform: 'translate(10,9)', style: `color:${DOCK_GLYPH_COLORS[effBucket] || 'var(--ink-muted)'}`,
    });
    const glyphId = glyphIdForNode(effBucket);
    populateGlyphHost(gHost, glyphId);
    if (badge && (badge.fullLabel || badge.text)) {
      const mp = addSvg(tg, 'g', { class: 'dock-task-model-badge' });
      const dims = populateModelBadge(mp, badge, { variant: 'dock', maxHeight: 18, gyroPriority: 5 });
      mpDims = dims.w || 18;
      const my = badge.kind === 'pill' ? 6 : Math.round(5 + Math.max(0, 18 - (dims.h || 18)) / 2);
      mp.setAttribute('transform', `translate(${DOCK.TASK_W - mpDims - 8},${my})`);
      mRes = Math.ceil(mpDims) + 13;
    }
    const pipsList = Array.isArray(t.witnessPips) ? t.witnessPips : [];
    const pipsHost = pipsList.length ? addSvg(tg, 'g', { class: 'node-wit-pips' }) : null;
    const pipsRes = pipsHost ? populateWitnessPips(pipsHost, pipsList, DOCK.TASK_W - 10, 31) : 0;
    const lbl = formatDockTaskText(br, t, mRes, pipsRes, badge?.kind || '', badge?.text || '', badgeFull, t.modelTag || '');
    const tipEl = addTip(tg, lbl.tip);
    const titleEl = addSvg(tg, 'text', { class: 'dock-task-title', x: 26, y: 19 }, lbl.title);
    const subEl = addSvg(tg, 'text', { class: 'dock-sub', x: 10, y: 35 }, lbl.sub);
    addSvg(tg, 'line', { class: 'dock-task-line', x1: 10, y1: 44, x2: DOCK.TASK_W - 10, y2: 44 });
    const tokEl = addSvg(tg, 'text', { class: lbl.tokCls, x: 10, y: 57 }, lbl.tkTxt);
    const metaEl = addSvg(tg, 'text', { class: 'dock-task-meta', x: DOCK.TASK_W - 10, y: 57, 'text-anchor': 'end' });
    if (t.durationLabel || t.genLabel) {
      populateMetaLine(metaEl, t.durationLabel || '', t.genLabel || '', Boolean(t.isRetry), 'dock-task-gen');
    }
    if (patches) {
      patches.push({
        kind: 'task', id: rawName, brId: br.swarmId, el: tg, tipEl, gHost, glyphId, bucket: effBucket, dockGhost,
        titleEl, subEl, tokEl, tokCls: lbl.tokCls, metaEl,
        metaSig: `${t.durationLabel || ''}|${t.genLabel || ''}|${t.isRetry ? 1 : 0}`,
        mRes, pipsRes, pipsCount: pipsList.length, pipsHost,
        pipsSig: pipsList.map((p) => `${p?.name || ''}:${p?.state || ''}`).join(','),
        badgeKey: t.modelTag || '', badgeKind: badge?.kind || '', badgeText: badge?.text || '', badgeFull,
      });
    }
  }

  function renderDockInto(container, dock, metrics, ox, oy, parentBucket, sharedDefs, patches) {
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
        const tipEl = addTip(g, `${branchMetaStr(br)}\nClick to expand inline; click ↗ to focus swarm.`);
        addStackBg(g, sec.w, sec.cardH, '', sec.stackLayers);
        g.appendChild(makeDockChevron(8, 9, false));
        const dp = br.depthLabel ? makeDockDepthPill(0, 6, br.depthLabel) : null;
        const titleEl = addSvg(g, 'text', { class: 'dock-title', x: 24, y: 19 },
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
        const subEl = addSvg(g, 'text', { class: 'dock-sub', x: 10, y: 42 }, trim(leftSub, leftMax));
        const statEl = addSvg(g, 'text', { class: 'dock-stat', x: sec.w - 10, y: 42, 'text-anchor': 'end' }, statStr);
        g.appendChild(makeDockHopButton(sec.w - 25, 5, br.swarmId, br.title));
        if (patches) {
          patches.push({ kind: 'single', id: br.swarmId, el: g, tipEl, titleEl, subEl, statEl, secW: sec.w, dpW: dp ? dp.w : 0, parentBucket });
        }
      } else if (sec.kind === 'drawer') {
        const br = sec.branch;
        const g = addSvg(container, 'g', { class: 'dock-drawer', 'data-bucket': br.bucket || 'ok', transform: tx(sx, curY) });
        addSvg(g, 'rect', { class: 'dock-drawer-bg', width: sec.w, height: sec.h, rx: 8 });
        const hdr = addSvg(g, 'g', {
          class: 'dock-drawer-hdr', role: 'button', tabindex: '-1',
          'data-dock-toggle': br.swarmId, 'aria-label': `Collapse child swarm ${br.title}`,
        });
        const hdrTipEl = addTip(hdr, `${branchMetaStr(br)}\nClick to collapse.`);
        addSvg(hdr, 'rect', { class: 'dock-hit', x: 2, y: 2, width: Math.max(40, sec.w - 32), height: DOCK.DRAWER_HDR, rx: 6 });
        hdr.appendChild(makeDockChevron(10, 10, true));
        let rightX = sec.w - 32;
        const statEl = addSvg(hdr, 'text', { class: 'dock-stat', x: rightX, y: 20, 'text-anchor': 'end' }, br.statLabel || '');
        if (br.statLabel) rightX -= Math.round(br.statLabel.length * 6.9 + 10);
        const durEl = addSvg(hdr, 'text', { class: 'dock-hdr-dur', x: rightX, y: 20, 'text-anchor': 'end' }, br.durationLabel || '');
        if (br.durationLabel) rightX -= Math.round(br.durationLabel.length * 6.8 + 10);
        const tokEl = addSvg(hdr, 'text', { class: 'dock-hdr-tok', x: rightX, y: 20, 'text-anchor': 'end' }, br.tokenLabel || '');
        if (br.tokenLabel) rightX -= Math.round(br.tokenLabel.length * 7.0 + 10);
        const dp = br.depthLabel ? makeDockDepthPill(0, 7, br.depthLabel) : null;
        const tStr = trim(br.title || br.swarmId, Math.max(6, Math.floor((rightX - 26 - (dp ? dp.w + 10 : 4)) / 7.2)));
        const titleEl = addSvg(hdr, 'text', { class: 'dock-drawer-title', x: 26, y: 20 }, tStr);
        if (dp) {
          dp.el.setAttribute('transform', tx(Math.max(26, Math.min(rightX - dp.w - 2, 26 + Math.round(tStr.length * 7.1) + 7)), 7));
          hdr.appendChild(dp.el);
        }
        g.appendChild(makeDockHopButton(sec.w - 26, 6, br.swarmId, br.title));
        let progWrap = null;
        let progSig = '';
        if (sec.progH > 0) {
          progWrap = addSvg(g, 'g', { class: 'dock-prog-wrap' });
          renderDockProgressBar(progWrap, br, sec.w, DOCK.DRAWER_HDR + 4, sharedDefs);
          progSig = dockProgressSegments(br).map((s) => `${s.bucket}:${s.label}`).join('|');
        }
        if (patches) {
          patches.push({
            kind: 'drawer',
            id: br.swarmId,
            el: g,
            hdr,
            hdrTipEl,
            statEl,
            durEl,
            tokEl,
            titleEl,
            dpEl: dp ? dp.el : null,
            dpW: dp ? dp.w : 0,
            secW: sec.w,
            progH: sec.progH || 0,
            progWrap,
            progSig,
          });
        }
        let bodyY = DOCK.DRAWER_PAD + DOCK.DRAWER_HDR + (sec.progH || 0);
        if (br.loading && !br.tasks?.length) {
          addSvg(g, 'text', { class: 'dock-sub', x: DOCK.DRAWER_PAD, y: bodyY + 15 }, 'Loading child swarm…');
        } else {
          for (const row of (sec.rows || [])) {
            let rx = Math.round((sec.w - row._w) / 2);
            row.forEach((it, idx) => {
              const t = it.task;
              const tileX = rx + Math.floor((it.fw - DOCK.TASK_W) / 2);
              renderDockTaskCard(g, br, t, tileX, bodyY, sharedDefs, patches);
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
                renderDockInto(g, t.dock, it.subM, rx + Math.floor((it.fw - it.subM.w) / 2), bodyY + DOCK.TASK_H + DOCK.STEM_H, t.bucket, sharedDefs, patches);
              }
              rx += it.fw + DOCK.TASK_GAP_X;
            });
            bodyY += row._h + DOCK.TASK_GAP_Y;
          }
          if (sec.pageCount > 1) {
            const py = bodyY - (sec.rows?.length ? DOCK.TASK_GAP_Y : 0) + 6;
            const pw = Math.max(180, sec.w - DOCK.DRAWER_PAD * 2);
            const pg = addSvg(g, 'g', { class: 'dock-pager', transform: tx(DOCK.DRAWER_PAD, py), 'data-dock-pager-swarm': br.swarmId });
            const mkPageBtn = (label, bx, targetPage, disabled) => {
              const bg = addSvg(pg, 'g', {
                class: `dock-page-btn${disabled ? ' is-disabled' : ''}`, role: 'button', tabindex: '-1',
                transform: tx(bx, 0), ...(disabled ? { 'aria-disabled': 'true' } : { 'data-dock-page': `${br.swarmId}:${targetPage}` }),
              });
              addSvg(bg, 'rect', { class: 'dock-depth-bg', x: 0, y: 2, width: 58, height: 22, rx: 6 });
              addSvg(bg, 'text', { class: 'dock-depth-text', x: 29, y: 17, 'text-anchor': 'middle', style: 'font-size:12px' }, label);
            };
            mkPageBtn('Prev', 0, sec.page - 1, sec.page <= 0);
            addSvg(pg, 'text', { class: 'dock-sub dock-pager-label', x: pw / 2, y: 17, 'text-anchor': 'middle', style: 'font-size:12px' },
              `${sec.pageStart + 1}–${sec.pageEnd} of ${sec.totalTasks}`);
            mkPageBtn('Next', pw - 58, sec.page + 1, sec.page >= sec.pageCount - 1);
            bodyY = py + DOCK.PAGER_H + 6;
          }
          if (br.orphanDock && sec.orphanMetrics) {
            renderDockInto(g, br.orphanDock, sec.orphanMetrics, Math.round((sec.w - sec.orphanMetrics.w) / 2), bodyY, br.bucket, sharedDefs, patches);
          } else if (!sec.rows?.length) addSvg(g, 'text', { class: 'dock-sub', x: DOCK.DRAWER_PAD, y: bodyY + 14 }, 'No tasks declared yet.');
        }
      } else if (sec.kind === 'folded') {
        const g = addSvg(container, 'g', { class: 'dock-folded', 'data-bucket': 'ok', transform: tx(sx, curY) });
        const hdr = addSvg(g, 'g', {
          class: 'dock-folded-hdr', role: 'button', tabindex: '-1', 'data-folded-toggle': dock.taskName,
          'aria-expanded': String(sec.open), 'aria-label': `${sec.open ? 'Collapse' : 'Expand'} ${sec.items.length} completed child swarms`,
        });
        const hdrTipEl = addTip(hdr, `${sec.items.length} completed child swarm${sec.items.length === 1 ? '' : 's'} folded (${dock.foldedStatLabel}). `
          + `Click to ${sec.open ? 'collapse' : 'expand'}.`);
        addStackBg(hdr, sec.w, DOCK.FOLDED_HDR, 'is-ok', sec.open ? 0 : 2);
        hdr.appendChild(makeDockChevron(10, 10, sec.open));
        const rightTxt = [dock.foldedTokenLabel && `${dock.foldedTokenLabel} tok`, dock.foldedStatLabel].filter(Boolean).join(' · ');
        const lblMax = Math.max(10, Math.floor((sec.w - rightTxt.length * 6.8 - 40) / 6.9));
        const lblEl = addSvg(hdr, 'text', { class: 'dock-folded-label', x: 25, y: 20 }, trim(`${sec.items.length} completed folded`, lblMax));
        const statEl = addSvg(hdr, 'text', { class: 'dock-stat is-ok', x: sec.w - 10, y: 20, 'text-anchor': 'end' }, rightTxt);
        const foldedRowRefs = [];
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
            const rTipEl = addTip(rg, branchMetaStr(br));
            addSvg(rg, 'rect', { class: 'dock-task-bg', width: rw, height: DOCK.FOLDED_ROW_H, rx: 6 });
            rg.appendChild(makeDockChevron(8, 8, false));
            const rm = dockMetaStr(br);
            const rMax = Math.max(8, Math.floor((rw - rm.length * 6.8 - (br.depthLabel ? br.depthLabel.length * 7.0 + 8 : 0) - 58) / 7.0));
            const rTitleEl = addSvg(rg, 'text', { class: 'dock-title', x: 23, y: 18 }, `${trim(br.title || br.swarmId, rMax)} ${br.depthLabel || ''}`.trimEnd());
            const rStatEl = addSvg(rg, 'text', { class: 'dock-stat', x: rw - 28, y: 18, 'text-anchor': 'end' }, rm);
            rg.appendChild(makeDockHopButton(rw - 24, 4, br.swarmId, br.title));
            foldedRowRefs.push({ id: br.swarmId, el: rg, tipEl: rTipEl, titleEl: rTitleEl, statEl: rStatEl, rw });
          });
        }
        if (patches) {
          patches.push({ kind: 'folded', id: dock.taskName || '', hdr, hdrTipEl, lblEl, statEl, secW: sec.w, rows: foldedRowRefs });
        }
      }
      curY += sec.h + DOCK.GAP;
    }
  }
  function dockPageSig(m) {
    if (!m?.sections?.length) return '';
    return m.sections.map((s) => {
      if (s.kind !== 'drawer') return '';
      const sub = (s.rows || []).flatMap((r) => r.map((it) => (it.subM ? dockPageSig(it.subM) : ''))).filter(Boolean).join(';');
      return `${s.page || 0}/${s.pageCount || 1}${sub ? `[${sub}]` : ''}${s.orphanMetrics ? `(${dockPageSig(s.orphanMetrics)})` : ''}`;
    }).join(',');
  }
  const dockContentSig = (box, dock) => `${box.w},${box.h}:${getDockProgressStyle()}:${dock?.sig || ''}:${dockPageSig(box.dockM)}`;
  const dockStructuralSig = (box, dock) => `${box.w},${box.h}:${getDockProgressStyle()}:${G.dockStructKey ? G.dockStructKey(dock) : (dock?.sig || '')}:${dockPageSig(box.dockM)}`;

  function patchDockTaskCard(p, br, t) {
    const rawName = String(t.name || t.title || '').trim();
    if (!p || p.kind !== 'task' || p.id !== rawName || p.brId !== br.swarmId) return false;
    if ((t.modelTag || '') !== p.badgeKey) return false;
    const pipsList = Array.isArray(t.witnessPips) ? t.witnessPips : [];
    if (pipsList.length !== p.pipsCount) return false;
    const lbl = formatDockTaskText(br, t, p.mRes, p.pipsRes, p.badgeKind, p.badgeText, p.badgeFull, p.badgeKey);
    if (lbl.effBucket !== p.bucket || lbl.dockGhost !== p.dockGhost) {
      p.bucket = lbl.effBucket;
      p.dockGhost = lbl.dockGhost;
      p.el.setAttribute('class', `dock-task is-dense${lbl.dockGhost ? ' is-ghost' : ''}${lbl.dockHold ? ' is-hold' : ''}`);
      p.el.setAttribute('data-bucket', lbl.effBucket);
      p.el.setAttribute('data-ghost', lbl.dockGhost ? 'true' : 'false');
      p.gHost.setAttribute('style', `color:${DOCK_GLYPH_COLORS[lbl.effBucket] || 'var(--ink-muted)'}`);
      const nextGlyph = glyphIdForNode(lbl.effBucket);
      if (nextGlyph !== p.glyphId) {
        p.glyphId = nextGlyph;
        populateGlyphHost(p.gHost, nextGlyph);
      }
    }
    if (p.titleEl.textContent !== lbl.title) p.titleEl.textContent = lbl.title;
    if (pipsList.length && p.pipsHost) {
      const pSig = pipsList.map((w) => `${w?.name || ''}:${w?.state || ''}`).join(',');
      if (pSig !== p.pipsSig) {
        p.pipsSig = pSig;
        populateWitnessPips(p.pipsHost, pipsList, DOCK.TASK_W - 10, 31);
      }
    }
    if (p.subEl.textContent !== lbl.sub) p.subEl.textContent = lbl.sub;
    if (p.tokCls !== lbl.tokCls) {
      p.tokCls = lbl.tokCls;
      p.tokEl.setAttribute('class', lbl.tokCls);
    }
    if (p.tokEl.textContent !== lbl.tkTxt) p.tokEl.textContent = lbl.tkTxt;
    const nextMetaSig = `${t.durationLabel || ''}|${t.genLabel || ''}|${t.isRetry ? 1 : 0}`;
    if (p.metaSig !== nextMetaSig) {
      p.metaSig = nextMetaSig;
      if (t.durationLabel || t.genLabel) {
        populateMetaLine(p.metaEl, t.durationLabel || '', t.genLabel || '', Boolean(t.isRetry), 'dock-task-gen');
      } else {
        clearEl(p.metaEl);
      }
    }
    if (p.tipEl && p.tipEl.textContent !== lbl.tip) p.tipEl.textContent = lbl.tip;
    return true;
  }

  function patchDockWalk(dock, metrics, parentBucket, sharedDefs, state) {
    if (!dock || !metrics) return false;
    const dockMetaStr = (br) => [br.tokenLabel, br.durationLabel, br.statLabel].filter(Boolean).join(' · ');
    const brById = new Map();
    if (Array.isArray(dock.branches)) {
      for (const b of dock.branches) if (b?.swarmId) brById.set(b.swarmId, b);
    }
    const foldedById = new Map();
    if (Array.isArray(dock.foldedDone)) {
      for (const b of dock.foldedDone) if (b?.swarmId) foldedById.set(b.swarmId, b);
    }
    for (const sec of metrics.sections) {
      const p = state.patches[state.idx++];
      if (!p || p.kind !== sec.kind) return false;
      if (sec.kind === 'single') {
        const br = brById.get(sec.branch?.swarmId) || sec.branch;
        if (p.id !== br.swarmId) return false;
        const bAttr = br.bucket || p.parentBucket || parentBucket || 'ok';
        if (p.el.getAttribute('data-bucket') !== bAttr) p.el.setAttribute('data-bucket', bAttr);
        const aria = `Expand child swarm ${br.title} (${br.depthLabel}, ${br.statLabel})`;
        if (p.el.getAttribute('aria-label') !== aria) p.el.setAttribute('aria-label', aria);
        const tip = `${branchMetaStr(br)}\nClick to expand inline; click ↗ to focus swarm.`;
        if (p.tipEl && p.tipEl.textContent !== tip) p.tipEl.textContent = tip;
        const nextTitle = trim(br.title || br.swarmId, Math.max(8, Math.floor((p.secW - 53 - (p.dpW ? p.dpW + 8 : 4)) / 7.1)));
        if (p.titleEl.textContent !== nextTitle) p.titleEl.textContent = nextTitle;
        const subParts = [br.tokenLabel, br.durationLabel, br.descendantCount > 1 ? `${br.descendantCount}x` : ''].filter(Boolean);
        const leftSub = subParts.length ? subParts.join(' · ')
          : (br.descendantCount > 1 ? `${br.descendantCount} nested swarms` : `${br.taskCount || 0} task${br.taskCount === 1 ? '' : 's'}`);
        const statStr = br.statLabel || '';
        const leftMax = Math.max(10, Math.floor((p.secW - 20 - (statStr ? statStr.length * 7.0 + 10 : 0)) / 6.7));
        const nextSub = trim(leftSub, leftMax);
        if (p.subEl.textContent !== nextSub) p.subEl.textContent = nextSub;
        if (p.statEl.textContent !== statStr) p.statEl.textContent = statStr;
      } else if (sec.kind === 'drawer') {
        const br = brById.get(sec.branch?.swarmId) || sec.branch;
        if (p.id !== br.swarmId) return false;
        const bAttr = br.bucket || 'ok';
        if (p.el.getAttribute('data-bucket') !== bAttr) p.el.setAttribute('data-bucket', bAttr);
        const aria = `Collapse child swarm ${br.title}`;
        if (p.hdr.getAttribute('aria-label') !== aria) p.hdr.setAttribute('aria-label', aria);
        const tip = `${branchMetaStr(br)}\nClick to collapse.`;
        if (p.hdrTipEl && p.hdrTipEl.textContent !== tip) p.hdrTipEl.textContent = tip;
        let rightX = p.secW - 32;
        const syncHdr = (el, val, mult) => {
          const txt = val || '';
          if (el.textContent !== txt) el.textContent = txt;
          el.setAttribute('x', String(rightX));
          if (txt) rightX -= Math.round(txt.length * mult + 10);
        };
        syncHdr(p.statEl, br.statLabel, 6.9);
        syncHdr(p.durEl, br.durationLabel, 6.8);
        syncHdr(p.tokEl, br.tokenLabel, 7.0);
        const tStr = trim(br.title || br.swarmId, Math.max(6, Math.floor((rightX - 26 - (p.dpW ? p.dpW + 10 : 4)) / 7.2)));
        if (p.titleEl.textContent !== tStr) p.titleEl.textContent = tStr;
        if (p.dpEl) p.dpEl.setAttribute('transform', tx(Math.max(26, Math.min(rightX - p.dpW - 2, 26 + Math.round(tStr.length * 7.1) + 7)), 7));
        if (p.progH > 0 && p.progWrap) {
          const nextProgSig = dockProgressSegments(br).map((s) => `${s.bucket}:${s.label}`).join('|');
          if (nextProgSig !== p.progSig) {
            p.progSig = nextProgSig;
            clearEl(p.progWrap);
            renderDockProgressBar(p.progWrap, br, p.secW, DOCK.DRAWER_HDR + 4, sharedDefs);
          }
        }
        if (!(br.loading && !br.tasks?.length)) {
          const taskById = new Map();
          if (Array.isArray(br.tasks)) {
            for (let ti = 0; ti < br.tasks.length; ti++) {
              const tk = br.tasks[ti];
              const nm = String(tk?.name || tk?.title || '').trim();
              if (nm) taskById.set(nm, tk);
            }
          }
          for (const row of (sec.rows || [])) {
            for (const it of row) {
              const rawNm = String(it.task?.name || it.task?.title || '').trim();
              const freshTask = taskById.get(rawNm) || it.task;
              if (!patchDockTaskCard(state.patches[state.idx++], br, freshTask)) return false;
              if (freshTask.dock && it.subM && !patchDockWalk(freshTask.dock, it.subM, freshTask.bucket, sharedDefs, state)) return false;
            }
          }
          if (br.orphanDock && sec.orphanMetrics && !patchDockWalk(br.orphanDock, sec.orphanMetrics, br.bucket, sharedDefs, state)) return false;
        }
      } else if (sec.kind === 'folded') {
        const rightTxt = [dock.foldedTokenLabel && `${dock.foldedTokenLabel} tok`, dock.foldedStatLabel].filter(Boolean).join(' · ');
        const lblMax = Math.max(10, Math.floor((p.secW - rightTxt.length * 6.8 - 40) / 6.9));
        const nextLbl = trim(`${sec.items.length} completed folded`, lblMax);
        if (p.lblEl.textContent !== nextLbl) p.lblEl.textContent = nextLbl;
        if (p.statEl.textContent !== rightTxt) p.statEl.textContent = rightTxt;
        const tip = `${sec.items.length} completed child swarm${sec.items.length === 1 ? '' : 's'} folded (${dock.foldedStatLabel}). Click to ${sec.open ? 'collapse' : 'expand'}.`;
        if (p.hdrTipEl && p.hdrTipEl.textContent !== tip) p.hdrTipEl.textContent = tip;
        if (sec.open) {
          if (sec.items.length !== p.rows.length) return false;
          for (let i = 0; i < sec.items.length; i += 1) {
            const oldBr = sec.items[i];
            const br = foldedById.get(oldBr?.swarmId) || oldBr;
            const r = p.rows[i];
            if (r.id !== br.swarmId) return false;
            if (r.el.getAttribute('data-bucket') !== (br.bucket || 'ok')) r.el.setAttribute('data-bucket', br.bucket || 'ok');
            const rTip = branchMetaStr(br);
            if (r.tipEl && r.tipEl.textContent !== rTip) r.tipEl.textContent = rTip;
            const rm = dockMetaStr(br);
            const rMax = Math.max(8, Math.floor((r.rw - rm.length * 6.8 - (br.depthLabel ? br.depthLabel.length * 7.0 + 8 : 0) - 58) / 7.0));
            const rTitle = `${trim(br.title || br.swarmId, rMax)} ${br.depthLabel || ''}`.trimEnd();
            if (r.titleEl.textContent !== rTitle) r.titleEl.textContent = rTitle;
            if (r.statEl.textContent !== rm) r.statEl.textContent = rm;
          }
        }
      }
    }
    return true;
  }

  function patchDockElement(g, node, box, sharedDefs) {
    if (!g || !g._dockMeta || !node?.dock || !box?.dockM || !Array.isArray(g._dockMeta.patches)) return false;
    const nextStruct = dockStructuralSig(box, node.dock);
    if (nextStruct !== g._dockMeta.structSig) return false;
    const state = { idx: 0, patches: g._dockMeta.patches };
    if (!patchDockWalk(node.dock, box.dockM, node.bucket, sharedDefs, state) || state.idx !== state.patches.length) {
      return false;
    }
    g._dockMeta.contentSig = dockContentSig(box, node.dock);
    return true;
  }

  function createDockElement(node, box, sharedDefs) {
    if (!node.dock || !box.dockM) return null;
    const g = svgEl('g', { class: 'g-dock', 'data-dock-for': node.key });
    const cx = box.x + box.w / 2;
    const stemTop = box.y + box.h;
    appendDockStem(g, cx, stemTop, DOCK.STEM_H, node.dock.bucket || node.bucket);
    const patches = [];
    renderDockInto(g, node.dock, box.dockM, Math.round(cx - box.dockM.w / 2), stemTop + DOCK.STEM_H, node.bucket, sharedDefs, patches);
    g._dockMeta = {
      contentSig: dockContentSig(box, node.dock),
      structSig: dockStructuralSig(box, node.dock),
      baseX: box.x,
      baseY: box.y,
      patches,
    };
    return g;
  }

  function setAttrIf(el, k, v) {
    const s = String(v);
    if (el.getAttribute(k) !== s) el.setAttribute(k, s);
  }
  function applyNodeBaseAttrs(el, node, effectiveBucket, isGhost, isHold, withModel) {
    setAttrIf(el, 'data-bucket', effectiveBucket);
    el.classList.toggle('is-ghost', isGhost);
    el.classList.toggle('is-hold', isHold);
    setAttrIf(el, 'data-ghost', isGhost ? 'true' : 'false');
    if (node.accordType) setAttrIf(el, 'data-accord', node.accordType);
    else if (el.getAttribute('data-accord') !== null) el.removeAttribute('data-accord');
    setAttrIf(el, 'aria-label', node.shape === 'cluster'
      ? `${node.title}, ${node.subtitle}. Press Enter to expand group.`
      : [node.title, node.subtitle, withModel ? (node.modelBadge?.fullLabel || node.modelTag) : ''].filter(Boolean).join(', '));
  }
  function patchNodeElement(node, el, skin, allowGyro, gyroMeta, badgeCache, opts) {
    if (!node || !el) return false;
    const refs = el._refs;
    const rawStatus = String(node.status || '').trim().toLowerCase();
    const isGhost = node.shape !== 'cluster' && (isGhostBucket(node.bucket) || isGhostBucket(rawStatus));
    const isHold = node.shape !== 'cluster' && (node.bucket === 'waiting_hold' || rawStatus === 'waiting_hold');
    const effectiveBucket = isHold ? 'waiting_hold' : node.bucket;
    const witSummary = computeWitnessSummary(node.witnessPips, effectiveBucket, rawStatus);
    const isReviewState = !isGhost && (effectiveBucket === 'review' || witSummary.inReview || (effectiveBucket === 'waiting' && (rawStatus === 'reported' || rawStatus === 'reviewed')));
    const isInputState = !isGhost && (effectiveBucket === 'needs_input' || effectiveBucket === 'input' || Boolean(node.needsInput) || (effectiveBucket === 'blocked' && (node.activityText === 'Needs input' || node.activityText === 'Needs approval' || rawStatus === 'waiting_input')));
    const isRecoveringState = !isGhost && (effectiveBucket === 'recovering' || effectiveBucket === 'recover' || Boolean(node.isRecovering));
    const visualState = isRecoveringState ? 'recovering' : isInputState ? 'needs_input' : isReviewState ? 'review' : '';
    const colorKey = visualState || effectiveBucket;
    if (refs.isProxy) {
      const pSig = `P\x1f${effectiveBucket || ''}\x1f${visualState}\x1f${isGhost ? 1 : 0}\x1f${isHold ? 1 : 0}\x1f${node.accordType || ''}\x1f${node.title || ''}\x1f${node.subtitle || ''}\x1f${refs.boxW}`;
      if (refs.stateSig === pSig) return false;
      refs.stateSig = pSig;
      applyNodeBaseAttrs(el, node, effectiveBucket, isGhost, isHold, false);
      if (visualState) setAttrIf(el, 'data-visual-state', visualState);
      else if (el.getAttribute('data-visual-state') !== null) el.removeAttribute('data-visual-state');
      if (refs.stripeEl) setAttrIf(refs.stripeEl, 'fill', NODE_STATUS_COLORS[colorKey] || '#64748b');
      if (refs.titleEl) {
        const shortTitle = trim(node.title || node.id || '', proxyNodeTitleMaxChars(refs.boxW));
        if (refs.titleEl.textContent !== shortTitle) refs.titleEl.textContent = shortTitle;
      }
      return true;
    }
    let resolvedBadge = badgeCache.get(node.key);
    if (resolvedBadge === undefined) {
      resolvedBadge = node.modelBadge || (node.modelTag ? N.fmt?.resolveModelBadge?.(node.modelTag, N.state?.models) : null) || null;
      badgeCache.set(node.key, resolvedBadge);
    }
    const useSharedOverlay = Boolean(opts?.useSharedOverlay);
    const nextSig = nodeStateSig(node, refs, resolvedBadge, refs.isDense && refs.crownEl ? skin : '', allowGyro, useSharedOverlay);
    if (refs.stateSig === nextSig) return false;
    refs.stateSig = nextSig;
    applyNodeBaseAttrs(el, node, effectiveBucket, isGhost, isHold, true);
    if (visualState) setAttrIf(el, 'data-visual-state', visualState);
    else if (el.getAttribute('data-visual-state') !== null) el.removeAttribute('data-visual-state');
    const nextTip = node.tooltip || `${node.title} — ${node.subtitle}`;
    if (refs._savedTip !== undefined) refs._savedTip = nextTip;
    else if (refs.tip.textContent !== nextTip) refs.tip.textContent = nextTip;
    const isDenseTask = refs.isDense && node.kind === 'task';
    let [reservedRight, subBadgeReserve, modelRightReserve] = [0, 0, 0];
    const dm = refs.isDense ? (refs.dm || denseCardMetrics({ w: refs.boxW, h: refs.boxH, wideInfo: refs.wideInfo })) : null;
    let ghostTextStart = refs.isDense ? dm.padX : (refs.shape === 'cluster' ? (refs.leftPad || 16) : ((refs.leftPad || 12) + 18));
    if (refs.shape === 'rect') {
      if (isGhost) {
        const ring = ensureGhostRing(el, refs);
        const ringKind = effectiveBucket === 'superseded' ? 'superseded' : 'cancelled';
        const ringX = refs.isDense ? dm.padX : (refs.leftPad || 12);
        const ringY = refs.isDense ? (dm.iconTopY + Math.round((dm.iconSize - 24) / 2)) : 14;
        setAttrs(ring, {
          'data-ring-kind': ringKind, 'data-ring-symbol': ringKind === 'superseded' ? '↩' : '×', transform: tx(ringX, ringY),
        });
        refs.ghostRingMark?.setAttribute('d', ringKind === 'superseded' ? GHOST_RING_RET_PATH : GHOST_RING_X_PATH);
        showEl(ring, true);
        ghostTextStart = refs.isDense ? (dm.padX + 32) : ((refs.leftPad || 12) + 30);
        if (!refs.isDense && refs.glyphHost) showEl(refs.glyphHost, false);
      } else {
        if (refs.ghostRingEl) showEl(refs.ghostRingEl, false);
        if (!refs.isDense && refs.glyphHost && refs.glyphHost.style?.display === 'none') showEl(refs.glyphHost, true);
      }
    }
    if (!isDenseTask) refs.titleEl?.setAttribute('x', String(ghostTextStart));
    const subStart = refs.isDense && !isGhost ? ghostTextStart + 16 : ghostTextStart;
    if (isDenseTask) {
      if (refs.glyphHost) showEl(refs.glyphHost, false);
      if (refs.subEl) {
        refs.subEl.setAttribute('x', String(isGhost ? ghostTextStart : ghostTextStart + 12));
        refs.subEl.setAttribute('y', String(dm.subY));
        showEl(refs.subEl, true);
      }
    } else {
      if (refs.workerEl) {
        if (refs.workerEl.textContent !== '') refs.workerEl.textContent = '';
        showEl(refs.workerEl, false);
      }
      if (refs.subEl) {
        refs.subEl.setAttribute('x', String(subStart));
        showEl(refs.subEl, true);
      }
      if (refs.isDense && refs.glyphHost) {
        refs.glyphHost.setAttribute('transform', tx(ghostTextStart, dm.subY - 10));
        showEl(refs.glyphHost, !isGhost);
      }
    }
    if (refs.isDense) {
      const stHex = NODE_STATUS_COLORS[colorKey] || '#64748b';
      const elHex = isGhost ? stHex : resolveNodeElementHex(resolvedBadge, stHex);
      const gradSig = `${stHex}|${elHex}|${isGhost ? 1 : 0}|${effectiveBucket === 'pending' ? 1 : 0}`;
      if (refs.gradSig !== gradSig) {
        refs.gradSig = gradSig;
        refs.accentEl?.setAttribute('fill', stHex);
        const showWash = !(isGhost || effectiveBucket === 'pending');
        if (refs.sharedDefs?.rootDefs) {
          showEl(refs.topWashEl, showWash);
          showEl(refs.mistEl, showWash);
          if (showWash) {
            const mId = ensureSharedDef(refs.sharedDefs, `mist-${cleanDefKey(elHex)}`, 'radialGradient',
              { cx: '94%', cy: '30%', r: '64%' }, (mg) => {
                addSvg(mg, 'stop', { offset: '0%', 'stop-color': elHex, 'stop-opacity': '0.24' });
                addSvg(mg, 'stop', { offset: '74%', 'stop-color': elHex, 'stop-opacity': '0' });
              });
            refs.mistEl?.setAttribute('fill', `url(#${mId})`);
            const tId = ensureSharedDef(refs.sharedDefs, `twash-${cleanDefKey(stHex)}`, 'linearGradient',
              { x1: '0%', y1: '0%', x2: '0%', y2: '100%' }, (tg) => {
                addSvg(tg, 'stop', { offset: '0%', 'stop-color': stHex, 'stop-opacity': '0.12' });
                addSvg(tg, 'stop', { offset: '48%', 'stop-color': stHex, 'stop-opacity': '0' });
              });
            refs.topWashEl?.setAttribute('fill', `url(#${tId})`);
          }
        } else {
          refs.mistStop0?.setAttribute('stop-color', elHex);
          refs.mistStop0?.setAttribute('stop-opacity', showWash ? '0.24' : '0');
          refs.topStop0?.setAttribute('stop-color', stHex);
          refs.topStop0?.setAttribute('stop-opacity', showWash ? '0.12' : '0');
        }
      }
      if (refs.crownEl) {
        const cSegs = nodeCrownSegments(node, effectiveBucket, witSummary, visualState);
        const cSig = `${skin}|${cSegs.join(',')}|${stHex}|${refs.boxW}`;
        if (refs.crownSig !== cSig) {
          refs.crownSig = cSig;
          const ch = renderNodeCrownBar(refs.crownEl, cSegs, refs.boxW, stHex, skin, refs.idSeed, refs.sharedDefs);
          refs.accentEl?.setAttribute('y', String(ch));
          refs.accentEl?.setAttribute('height', String(Math.max(10, refs.boxH - ch)));
        }
      }
    }
    if (refs.shape === 'rect') {
      if (node.subSwarmId && node.subSwarmBadge) {
        const sbEl = ensureSubBadge(el, refs);
        const pillW = Math.min(Math.max(42, Math.round(node.subSwarmBadge.length * 7.2 + 14)), Math.max(44, refs.boxW - 44));
        setAttrs(sbEl, {
          'data-subswarm-id': node.subSwarmId, 'aria-label': `Open child swarm ${node.subSwarmBadge}`,
          transform: `translate(${Math.max(24, refs.boxW - pillW - (node.convId ? 38 : 10))},${refs.isDense ? dm.subBadgeY : 5})`,
        });
        showEl(sbEl, true);
        refs.subBadgeBg.setAttribute('width', String(pillW));
        refs.subBadgeTxt.textContent = trim(node.subSwarmBadge, Math.max(4, Math.floor((pillW - 10) / 7)));
        subBadgeReserve = pillW + (node.convId ? 28 : 4);
        reservedRight = subBadgeReserve;
      } else if (refs.subBadgeEl) {
        refs.subBadgeEl.setAttribute('data-subswarm-id', '');
        showEl(refs.subBadgeEl, false);
      }
    }
    if (refs.modelPillEl) {
      const badge = resolvedBadge;
      if (badge && (badge.fullLabel || badge.text)) {
        const iconSize = refs.isDense ? dm.iconSize : 24;
        const sig = `${badge.sig}:${badge.kind}:${badge.pack}:${iconSize}:${allowGyro ? 1 : 0}:${useSharedOverlay ? 1 : 0}`;
        if (refs.modelBadgeSig !== sig) {
          const d = populateModelBadge(refs.modelPillEl, badge, {
            variant: 'node', seed: node.key, size: iconSize, allowGyro, useSharedOverlay, suppressNativeTip: true,
            gyroPriority: gyroMeta?.prio, inViewport: gyroMeta?.inVis,
            onGyroEvict: useSharedOverlay ? null : makeGyroEvictHandler(refs, node.key, badge, iconSize),
          });
          Object.assign(refs, {
            modelBadgeSig: sig, modelBadgeW: d.w, modelBadgeH: d.h,
            hasGyro: Boolean(refs.modelPillEl.classList?.contains?.('is-gyro')),
            overlayBadge: d.overlayBadge || null,
          });
        }
        const [bw, bh] = [refs.modelBadgeW || iconSize, refs.modelBadgeH || 24];
        const hopReserve = (node.alwaysShowHop && node.convId) ? (refs.isDense ? ((dm?.hopXOff || 36) + 6) : 34) : 0;
        const rOff = subBadgeReserve ? (subBadgeReserve + 10) : (hopReserve || (refs.isDense ? 10 : (badge.kind === 'pill' ? 8 : 5)));
        const topY = refs.isDense ? (bh >= 24 ? dm.iconTopY : dm.iconTopYSmall) : (bh >= 24 ? 5 : bh >= 20 ? 6 : 7);
        const pillX = Math.max(24, refs.boxW - bw - rOff);
        refs.modelPillEl.setAttribute('transform', `translate(${pillX},${topY})`);
        refs.overlayX = pillX;
        refs.overlayY = topY;
        refs.overlayPrio = gyroMeta?.prio || 0;
        showEl(refs.modelPillEl, true);
        setAttrIf(el, 'data-has-model-badge', 'true');
        modelRightReserve = bw + rOff;
        reservedRight = Math.max(reservedRight, modelRightReserve + 4, node.convId ? 30 : 0);
      } else {
        if (refs.modelBadgeSig !== '') {
          gyroUnregisterSubtree(refs.modelPillEl);
          clearEl(refs.modelPillEl);
          refs.modelPillEl.removeAttribute('data-model-tone');
          refs.modelPillEl.removeAttribute('data-provider');
          Object.assign(refs, { modelBadgeSig: '', modelBadgeW: 0, modelBadgeH: 0, hasGyro: false, overlayBadge: null, overlayX: 0, overlayY: 0, overlayPrio: 0 });
        }
        showEl(refs.modelPillEl, false);
        setAttrIf(el, 'data-has-model-badge', 'false');
        if (node.convId) reservedRight = Math.max(reservedRight, (node.alwaysShowHop && refs.isDense) ? ((dm?.hopXOff || 36) + 2) : 30);
      }
    }
    if (refs.shape === 'rect' && !refs.isDense) {
      const tok = (!node.subSwarmBadge && node.tokenLabel) ? node.tokenLabel : '';
      if (tok) {
        const tokEl = ensureTokenEl(el, refs);
        const tokX = modelRightReserve > 0 ? Math.max(40, refs.boxW - modelRightReserve - 6) : (refs.boxW - 10);
        tokEl.setAttribute('x', String(tokX));
        tokEl.textContent = tok;
        showEl(tokEl, true);
        reservedRight = Math.max(reservedRight, (refs.boxW - tokX) + Math.round(tok.length * 6.9 + 8));
      } else if (refs.tokenEl) {
        refs.tokenEl.textContent = '';
        showEl(refs.tokenEl, false);
      }
    }
    let subRightReserve = refs.isDense ? (modelRightReserve > 0 ? modelRightReserve + 6 : 8) : 0;
    if (refs.shape === 'rect' && !isDenseTask) {
      const pillBucket = isHold ? 'waiting_hold' : (isGhostBucket(node.bucket) ? node.bucket : (isGhostBucket(rawStatus) ? rawStatus : ''));
      const pillLabel = node.statusPillLabel || (isHold ? 'On hold'
        : pillBucket ? (formatStatusLabel ? formatStatusLabel(pillBucket) : sentenceCase(pillBucket)) : '');
      if (pillLabel) {
        const spEl = ensureStatusPill(el, refs, dm);
        const pillTxt = trim(pillLabel, 12);
        const pillW = Math.min(Math.max(46, Math.round(pillTxt.length * 6.7 + 14)), Math.max(48, refs.boxW - 44));
        const placeRow2 = Boolean(subBadgeReserve || modelRightReserve);
        const pillX = refs.isDense
          ? Math.max(28, refs.boxW - pillW - (modelRightReserve ? modelRightReserve + 8 : 10))
          : Math.max(28, refs.boxW - pillW - 8);
        spEl.setAttribute('transform', `translate(${pillX},${refs.isDense ? dm.row2PillY : (placeRow2 ? 25 : 6)})`);
        spEl.setAttribute('data-status-bucket', pillBucket || effectiveBucket || '');
        refs.statusBg.setAttribute('width', String(pillW));
        if (refs.statusTxt.textContent !== pillTxt) refs.statusTxt.textContent = pillTxt;
        if (refs.statusTip) refs.statusTip.textContent = pillTxt;
        showEl(spEl, true);
        if (refs.isDense || placeRow2) subRightReserve = Math.max(subRightReserve, (refs.boxW - pillX) + 6);
        else reservedRight = Math.max(reservedRight, pillW + 10);
      } else if (refs.statusPillEl) {
        refs.statusPillEl.removeAttribute('data-status-bucket');
        showEl(refs.statusPillEl, false);
      }
    } else if (refs.statusPillEl) {
      refs.statusPillEl.removeAttribute('data-status-bucket');
      showEl(refs.statusPillEl, false);
    }
    if (refs.isDense) {
      const whyRaw = isDenseTask && !isGhost ? String(node.whyText || '').trim() : '';
      const hostLbl = node.hostTag || (node.hostFull ? cleanFullHostLabel(node.hostFull, '') : '');
      let row3RightX = refs.boxW - dm.padX;
      if (isDenseTask && !whyRaw && hostLbl) {
        const fullHost = cleanFullHostLabel(node.hostFull, hostLbl);
        const charW = dm.metaFont >= 12.3 ? 7.8 : 7.4;
        const rightEdge = refs.boxW - dm.padX;
        const minHx = Math.max(82, dm.wideInfo ? 88 : 82);
        const maxPillW = Math.min(dm.wideInfo ? 148 : 104, Math.max(0, rightEdge - minHx));
        const fullCandidate = `☁ ${trim(fullHost, 16)}`;
        const fullNeedW = Math.max(46, Math.round(fullCandidate.length * charW + 14));
        const compactCandidate = `☁ ${trim(hostLbl, 10)}`;
        const compactNeedW = Math.max(46, Math.round(compactCandidate.length * charW + 14));
        const useFull = dm.wideInfo && fullHost && fullNeedW <= maxPillW;
        const displayHost = useFull ? fullCandidate : compactCandidate;
        const hW = Math.min(maxPillW || 104, useFull ? fullNeedW : compactNeedW);
        const hx = Math.max(minHx, rightEdge - hW);
        if (rightEdge - hx >= 42) {
          const hpEl = ensureHostPill(el, refs, dm);
          hpEl.setAttribute('transform', tx(hx, dm.row3PillY));
          refs.hostBg.setAttribute('width', String(hW));
          if (refs.hostTxt.textContent !== displayHost) refs.hostTxt.textContent = displayHost;
          if (refs.hostTip) refs.hostTip.textContent = `Remote host: ${node.hostFull || hostLbl} (Comlink)`;
          showEl(hpEl, true);
          row3RightX = hx - 6;
        } else if (refs.hostPillEl) showEl(refs.hostPillEl, false);
      } else if (refs.hostPillEl) showEl(refs.hostPillEl, false);

      const rightEdge = refs.boxW - dm.padX;
      const shieldSlotW = dm.metaFont >= 12.3 ? 58 : 54;
      const wantWitBadge = Boolean(
        isDenseTask
          ? (witSummary.dissent > 0 || effectiveBucket === 'failed' || (witSummary.tot > 0 && (effectiveBucket === 'ok' || witSummary.inReview)))
          : (witSummary.dissent > 0 || (witSummary.tot > 0 && (effectiveBucket === 'ok' || witSummary.inReview)))
      );
      if (wantWitBadge) {
        const wbEl = ensureWitBadge(el, refs);
        const wbSig = `${witSummary.tot}|${witSummary.ok}|${witSummary.dissent}|${witSummary.inReview ? 1 : 0}|${effectiveBucket}|${rightEdge}|${dm.footerY}|${dm.metaFont}`;
        if (refs.witBadgeSig !== wbSig) {
          refs.witBadgeSig = wbSig;
          refs.witBadgeW = populateWitnessBadge(wbEl, witSummary, effectiveBucket, rightEdge, dm.footerY, dm.metaFont);
        }
      } else if (refs.witBadgeEl) {
        refs.witBadgeSig = '';
        refs.witBadgeW = 0;
        showEl(refs.witBadgeEl, false);
      }
      let footLeftMaxX = wantWitBadge ? (rightEdge - Math.max(shieldSlotW, refs.witBadgeW || 0) - 6) : rightEdge;
      if (isDenseTask && node.isRetry && node.genLabel) {
        const rpEl = ensureRetryPill(el, refs, dm);
        const rCharW = dm.metaFont >= 12.3 ? 7.8 : 7.4;
        const rW = Math.max(26, Math.round(node.genLabel.length * rCharW + 12));
        const rx = Math.round(rightEdge - shieldSlotW - 6 - rW);
        rpEl.setAttribute('transform', tx(rx, dm.retryPillY));
        refs.retryBg.setAttribute('width', String(rW));
        if (refs.retryTxt.textContent !== node.genLabel) refs.retryTxt.textContent = node.genLabel;
        showEl(rpEl, true);
        footLeftMaxX = Math.min(footLeftMaxX, rx - 6);
      } else if (refs.retryPillEl) showEl(refs.retryPillEl, false);

      if (isDenseTask) {
        if (!isGhost) {
          const dotEl = ensureActivityDot(el, refs);
          const dotColor = ACTIVITY_DOT_COLORS[colorKey] || '#64748b';
          const pulse = effectiveBucket === 'running' || visualState === 'recovering' || effectiveBucket === 'blocked' || effectiveBucket === 'failed' || visualState === 'needs_input';
          const dotSig = `${dotColor}|${pulse ? 1 : 0}|${ghostTextStart}|${dm.subY}`;
          if (refs.actDotSig !== dotSig) {
            refs.actDotSig = dotSig;
            dotEl.setAttribute('transform', tx(ghostTextStart + 3.5, dm.subY - 4));
            refs.actCoreEl.setAttribute('fill', dotColor);
            refs.actHaloEl.setAttribute('fill', dotColor);
            refs.actHaloEl.classList.toggle('is-pulsing', pulse);
          }
          showEl(dotEl, true);
        } else if (refs.actDotEl) {
          showEl(refs.actDotEl, false);
        }
        const rawActivity = node.activityText || (
          visualState === 'recovering' ? 'Recovering'
          : visualState === 'needs_input' ? 'Needs input'
          : visualState === 'review' ? 'In review'
          : effectiveBucket === 'running' ? 'Running'
          : effectiveBucket === 'waiting' ? 'In review'
          : effectiveBucket === 'ok' ? 'Accepted'
          : effectiveBucket === 'blocked' ? 'Blocked'
          : effectiveBucket === 'waiting_hold' ? 'On hold'
          : effectiveBucket === 'failed' ? 'Failed'
          : effectiveBucket === 'pending' ? 'Queued'
          : (formatStatusLabel ? formatStatusLabel(effectiveBucket) : '')
        );
        const subX = isGhost ? ghostTextStart : (ghostTextStart + 12);
        const subAvailPx = Math.max(24, refs.boxW - subX - (modelRightReserve > 0 ? modelRightReserve + 6 : dm.padX));
        const subText = trim(rawActivity, Math.max(4, Math.floor(subAvailPx / (dm.metaFont * 0.60))));
        if (refs.subEl && refs.subEl.textContent !== subText) refs.subEl.textContent = subText;

        if (refs.workerEl) {
          refs.workerEl.classList?.toggle?.('is-why', Boolean(whyRaw));
          const workerCharPx = whyRaw ? (dm.metaFont >= 12.3 ? 6.8 : 6.4) : (dm.metaFont >= 12.3 ? 7.8 : 7.4);
          const workerStr = whyRaw ? `↳ ${whyRaw}` : (node.assigneeLabel || '');
          const workerAvailPx = Math.max(0, row3RightX - dm.padX);
          const workerText = workerStr ? trim(workerStr, Math.max(4, Math.floor(workerAvailPx / workerCharPx))) : '';
          setAttrs(refs.workerEl, { x: dm.padX, y: dm.workerY });
          if (refs.workerEl.textContent !== workerText) refs.workerEl.textContent = workerText;
          showEl(refs.workerEl, Boolean(workerText));
        }

        if (refs.meterTrackEl && refs.meterFillEl) {
          showEl(refs.meterTrackEl, true);
          const trackW = Math.max(8, refs.boxW - dm.padX * 2);
          const meterMode = (isGhost || isHold) ? 'empty'
            : (effectiveBucket === 'running' || visualState === 'recovering') ? 'indet'
            : (effectiveBucket === 'ok' || visualState === 'review' || effectiveBucket === 'failed' || effectiveBucket === 'blocked' || visualState === 'needs_input') ? 'full'
            : 'empty';
          const stHex = NODE_STATUS_COLORS[colorKey] || '#64748b';
          const mSig = `${meterMode}|${stHex}|${trackW}|${dm.padX}|${dm.meterY}`;
          if (refs.meterSig !== mSig) {
            refs.meterSig = mSig;
            if (meterMode === 'empty') {
              refs.meterFillEl.classList?.toggle?.('is-empty', true);
              refs.meterFillEl.classList?.toggle?.('is-indeterminate', false);
              refs.meterFillEl.classList?.toggle?.('is-full', false);
              showEl(refs.meterFillEl, false);
            } else if (meterMode === 'indet') {
              const indetW = Math.max(24, Math.round(trackW * 0.36));
              const travel = Math.max(4, trackW - indetW);
              setAttrs(refs.meterFillEl, {
                x: dm.padX, y: dm.meterY, width: indetW, height: dm.meterH, fill: stHex,
                style: `--meter-travel:${travel}px`,
              });
              refs.meterFillEl.classList?.toggle?.('is-empty', false);
              refs.meterFillEl.classList?.toggle?.('is-indeterminate', true);
              refs.meterFillEl.classList?.toggle?.('is-full', false);
              showEl(refs.meterFillEl, true);
            } else {
              refs.meterFillEl.classList?.toggle?.('is-empty', false);
              refs.meterFillEl.classList?.toggle?.('is-indeterminate', false);
              refs.meterFillEl.classList?.toggle?.('is-full', true);
              setAttrs(refs.meterFillEl, { x: dm.padX, y: dm.meterY, width: trackW, height: dm.meterH, fill: stHex, style: '' });
              showEl(refs.meterFillEl, true);
            }
          }
        }

        const durRaw = node.durationLabel || '';
        const durMaxCols = Math.max(0, Math.floor((footLeftMaxX - dm.padX) / (dm.metaFont >= 12.3 ? 7.8 : 7.4)));
        const durStr = (durRaw && durMaxCols >= 2) ? trim(durRaw, durMaxCols) : '';
        if (refs.footerTokEl) {
          setAttrIf(refs.footerTokEl, 'x', dm.padX);
          if (refs.footerTokEl.textContent !== durStr) refs.footerTokEl.textContent = durStr;
        }
        if (refs.footerMetaEl && refs.footerMetaEl.textContent !== '') refs.footerMetaEl.textContent = '';
      } else {
        if (refs.actDotEl) showEl(refs.actDotEl, false);
        if (refs.meterTrackEl) showEl(refs.meterTrackEl, false);
        if (refs.meterFillEl) showEl(refs.meterFillEl, false);
        const footRightX = wantWitBadge ? (rightEdge - Math.max(shieldSlotW, refs.witBadgeW || 0) - 6) : rightEdge;
        const cols = Math.max(0, Math.floor((footRightX - dm.padX) / (dm.metaFont * 0.65)));
        const duration = node.durationLabel || (effectiveBucket === 'pending' ? 'queued' : '');
        const durStr = duration.length <= cols ? duration : '';
        if (refs.footerTokEl) {
          setAttrIf(refs.footerTokEl, 'x', dm.padX);
          const label = node.tokenLabel || '';
          const remaining = cols - (durStr ? durStr.length + 2 : 0);
          const text = remaining >= 3 ? trim(label, remaining) : '';
          if (refs.footerTokEl.textContent !== text) refs.footerTokEl.textContent = text;
        }
        if (refs.footerMetaEl) {
          setAttrIf(refs.footerMetaEl, 'x', Math.round(footRightX));
          if (refs.footerMetaEl.textContent !== durStr) refs.footerMetaEl.textContent = durStr;
        }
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
        const mSig = `${node.durationLabel || ''}|${node.genLabel || ''}|${node.isRetry ? 1 : 0}`;
        if (refs.metaSig !== mSig) {
          refs.metaSig = mSig;
          populateMetaLine(refs.footerMetaEl, node.durationLabel || '', node.genLabel || '', Boolean(node.isRetry), 'node-footer-gen');
        }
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
          clusterRightReserve = Math.max(Math.ceil(cd.count.length * 11.2), cd.unit ? Math.ceil(cd.unit.length * 6.8) : 0) + 18;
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
      const titleAvailPx = Math.max(32, refs.boxW - ghostTextStart - (refs.shape === 'hex' ? 14 : (reservedRight > 0 ? reservedRight + 4 : 12)));
      if (isDenseTask) {
        const line1Max = Math.max(isGhost || reservedRight > 0 ? 4 : 8, Math.floor(titleAvailPx / titleCharPx));
        applyWrappedTitle(refs.titleEl, refs, node.title, ghostTextStart, dm, line1Max, line1Max);
      } else {
        if (refs.titleWrapSig) {
          refs.titleWrapSig = '';
          if (refs.titleEl.children && refs.titleEl.children.length) clearEl(refs.titleEl);
          if (refs.isDense) refs.titleEl.setAttribute('y', String(dm.titleY));
        }
        const nextTitle = trim(node.title, Math.max(isGhost || reservedRight > 0 ? 4 : 8, Math.floor(titleAvailPx / titleCharPx)));
        const rawSub = node.subtitle || (isHold ? 'On hold' : '');
        const subCharPx = refs.isDense ? (6.6 + dm.hT * 0.3) : 6.7;
        const subAvailPx = refs.boxW - subStart - (refs.shape === 'hex' ? 14 : (subRightReserve > 0 ? subRightReserve + 2 : 12));
        const nextSub = subAvailPx < 22 ? '' : trim(rawSub, Math.max(isGhost || subRightReserve > 0 ? 3 : 8, Math.floor(subAvailPx / subCharPx)));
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
    }
    if (refs.hopEl) {
      const cid = node.convId || '';
      const alwaysHop = Boolean(cid && node.alwaysShowHop);
      el.setAttribute('data-has-hop', cid ? 'true' : 'false');
      el.setAttribute('data-hop-always', alwaysHop ? 'true' : 'false');
      setAttrs(refs.hopEl, { 'data-hop-conv': cid, 'aria-label': cid ? (node.hopLabel || `Open chat for ${node.title}`) : '' });
      showEl(refs.hopEl, Boolean(cid));
    }
    return true;
  }

  Object.assign(G, {
    createDockElement, createEdgeElement, createNodeElement, createProxyNodeElement,
    denseCardMetrics, dockContentSig, dockStructuralSig, patchDockElement, patchNodeElement,
    updateEdgeGeometry, updateNodeGeometry,
  });
})(window);
