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
    if (!el) return;
    const want = on ? '' : 'none';
    if (el.style.display !== want) el.style.display = want;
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
      { rFrac: 0.34, count: 1, tiltX: 0.90, tiltZ: -0.48, speed: 3.6, prec: 0.18, lum: 0.95, outer: true },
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
  const RGBA_CACHE_MAX = 64;
  const GYRO_GRAD_MAX = 64;
  const GYRO_GRAD_REF = 64;
  const rgbaCache = new Map();
  let gyroGradCache = new WeakMap();
  const rgbA = (rgb, a) => {
    const r = Math.max(0, Math.min(255, rgb[0] | 0));
    const g = Math.max(0, Math.min(255, rgb[1] | 0));
    const b = Math.max(0, Math.min(255, rgb[2] | 0));
    const qa = Math.max(0, Math.min(255, Math.round(Math.max(0, Math.min(1, a)) * 255)));
    const key = (r * 16777216) + (g << 16) + (b << 8) + qa;
    const hit = rgbaCache.get(key);
    if (hit !== undefined) {
      rgbaCache.delete(key);
      rgbaCache.set(key, hit);
      return hit;
    }
    const str = `rgba(${r},${g},${b},${(qa / 255).toFixed(3)})`;
    if (rgbaCache.size >= RGBA_CACHE_MAX) rgbaCache.delete(rgbaCache.keys().next().value);
    rgbaCache.set(key, str);
    return str;
  };
  function getGyroCtxGrad(ctx, key, builder, a, b, c) {
    let map = gyroGradCache.get(ctx);
    if (!map) {
      map = new Map();
      gyroGradCache.set(ctx, map);
    } else {
      const hit = map.get(key);
      if (hit !== undefined) {
        map.delete(key);
        map.set(key, hit);
        return hit;
      }
    }
    const grad = builder(ctx, a, b, c);
    if (map.size >= GYRO_GRAD_MAX) map.delete(map.keys().next().value);
    map.set(key, grad);
    return grad;
  }
  function fillScaledGyroRadial(ctx, key, x, y, r, builder, a, b, c) {
    if (!(r > 0) || !ctx || typeof ctx.createRadialGradient !== 'function' || typeof ctx.transform !== 'function') return false;
    const sc = r / GYRO_GRAD_REF;
    ctx.save();
    ctx.transform(sc, 0, 0, sc, x, y);
    ctx.fillStyle = getGyroCtxGrad(ctx, key, builder, a, b, c);
    ctx.beginPath();
    ctx.arc(0, 0, GYRO_GRAD_REF, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
    return true;
  }

  const GYRO_SPEC_MAX = 64;
  const gyroSpecCache = new Map();
  function resolveGyroSpec(elKey) {
    const raw = String(elKey || '').toLowerCase();
    if (gyroSpecCache.has(raw)) return gyroSpecCache.get(raw);
    const isNext = raw.endsWith(':next');
    const key = isNext ? raw.slice(0, -5) : raw;
    const plasma = N.fmt?.ELEMENT_PLASMA?.[key] || N.fmt?.ELEMENT_PLASMA?.ti
      || { z: 10, shells: [2, 8], colors: ['#ff5722', '#ff9800', '#fff3c4'] };
    const [c1Hex, c2Hex, coreHex] = plasma.colors;
    const spec = {
      key, rawKey: raw, isNext, z: plasma.z || 10, coreType: plasma.core || 'nucleus',
      celestial: Boolean(plasma.celestial), cathedral: Boolean(plasma.cathedral),
      c1: hexRgb(c1Hex), c2: hexRgb(c2Hex), core: hexRgb(coreHex), coreHex,
      planes: GYRO_PLANES_PRESET[key] || buildGyroPlanes(plasma.shells),
    };
    if (gyroSpecCache.size >= GYRO_SPEC_MAX) gyroSpecCache.delete(gyroSpecCache.keys().next().value);
    gyroSpecCache.set(raw, spec);
    return spec;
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

  function drawGyroCore(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t) {
    if (spec.coreType === 'bolt' && N._graphCathedral?.drawBolt?.(ctx, cx, cy, s, c1, c2, core, coreHex, spec.key === 'flash-lite')) {
      return;
    }
    G.drawGyroCore?.(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t);
  }

  function zeroCanvas(cv) {
    if (!cv) return;
    try { if (cv.width !== 0) cv.width = 0; if (cv.height !== 0) cv.height = 0; } catch (_) {}
  }

  let celestialChunkRequested = false;
  const hasCelestialRenderer = () => Boolean(N._graphCelestial?.draw || N.celestial?.draw || N._celestialLoaded);
  const releaseCelestial = () => { (N.celestial?.release || N._graphCelestial?.release)?.(); };
  function maybeLoadCelestialChunk(elKey) {
    if (celestialChunkRequested || hasCelestialRenderer() || typeof N.chunks?.load !== 'function') return;
    const key = String(elKey || '').toLowerCase().replace(/:next$/, '');
    if (!key) return;
    const plasma = N.fmt?.ELEMENT_PLASMA?.[key];
    if (!plasma?.celestial && key !== 'astra' && key !== 'sol' && key !== 'terra' && key !== 'luna') return;
    celestialChunkRequested = true;
    Promise.resolve(N.chunks.load('celestial')).then((ok) => {
      if (ok && hasCelestialRenderer()) { redrawAllGyroCanvases(); gyroSchedule(); }
      else celestialChunkRequested = false;
    }).catch(() => { celestialChunkRequested = false; });
  }

  const gyroSpriteCache = new Map();
  const GYRO_SPRITE_MAX = 48;
  function clearGyroSpriteCache() {
    for (const old of gyroSpriteCache.values()) zeroCanvas(old);
    gyroSpriteCache.clear();
  }
  function gyroSpriteGet(key, builder) {
    const hit = gyroSpriteCache.get(key);
    if (hit !== undefined) {
      gyroSpriteCache.delete(key);
      gyroSpriteCache.set(key, hit);
      return hit;
    }
    if (typeof document === 'undefined' || typeof document.createElement !== 'function') return null;
    try {
      const sprite = builder();
      if (!sprite) return null;
      if (gyroSpriteCache.size >= GYRO_SPRITE_MAX) {
        const oldest = gyroSpriteCache.keys().next().value;
        zeroCanvas(gyroSpriteCache.get(oldest));
        gyroSpriteCache.delete(oldest);
      }
      gyroSpriteCache.set(key, sprite);
      return sprite;
    } catch (_) {
      return null;
    }
  }

  function getGyroPlateSprite(spec, s, isLight, bKey, c1, c2, b, hi) {
    const sq = Math.max(12, Math.round(s / 4) * 4);
    const px = Math.max(24, Math.min(96, Math.round(sq * 1.5)));
    const key = `p|${spec.key}|${px}|${isLight ? 1 : 0}|${bKey}`;
    return gyroSpriteGet(key, () => {
      const off = document.createElement('canvas');
      off.width = px;
      off.height = px;
      const octx = off.getContext('2d');
      if (!octx) return null;
      const sc = px / s;
      octx.setTransform(sc, 0, 0, sc, 0, 0);
      const [cx, cy, pad, rad] = [s / 2, s / 2, s * 0.035, s * 0.20];
      gyroRoundRect(octx, pad, pad, s - pad * 2, s - pad * 2, rad);
      octx.fillStyle = isLight ? '#0f131d' : '#090c14';
      octx.fill();
      const isLite = spec.key === 'flash-lite';
      const glowMul = isLite ? 0.65 : 1;
      const bgGrad = octx.createRadialGradient(cx, cy, s * 0.04, cx, cy, s * 0.54);
      bgGrad.addColorStop(0, rgbA(c1, 0.17 * glowMul * b));
      bgGrad.addColorStop(0.68, rgbA(c2, 0.05 * glowMul * b));
      bgGrad.addColorStop(1, rgbA(c1, 0));
      octx.fillStyle = bgGrad;
      octx.fill();
      octx.lineWidth = Math.max(isLite ? 1.0 : 1.15, s * (isLite ? 0.018 : 0.025)) * (1 + hi * 0.14);
      octx.strokeStyle = rgbA(c1, (isLite ? 0.44 : 0.68) * b);
      octx.stroke();
      return off;
    });
  }

  function getGyroDotSprite(col, core, coreHex) {
    const key = `e|${col[0]},${col[1]},${col[2]}|${coreHex}`;
    return gyroSpriteGet(key, () => {
      const dim = 24;
      const half = dim / 2;
      const off = document.createElement('canvas');
      off.width = dim;
      off.height = dim;
      const octx = off.getContext('2d');
      if (!octx) return null;
      const g = octx.createRadialGradient(half, half, 0, half, half, half);
      g.addColorStop(0, rgbA(core, 0.96));
      g.addColorStop(0.38, rgbA(col, 0.72));
      g.addColorStop(1, rgbA(col, 0));
      octx.fillStyle = g;
      octx.beginPath();
      octx.arc(half, half, half, 0, Math.PI * 2);
      octx.fill();
      octx.fillStyle = coreHex;
      octx.beginPath();
      octx.arc(half, half, half * 0.42, 0, Math.PI * 2);
      octx.fill();
      return off;
    });
  }

  function buildElectronGrad(ctx, col, core, rad) {
    const r = rad || GYRO_GRAD_REF;
    const g = ctx.createRadialGradient(0, 0, 0, 0, 0, r);
    g.addColorStop(0, rgbA(core, 0.96));
    g.addColorStop(0.38, rgbA(col, 0.72));
    g.addColorStop(1, rgbA(col, 0));
    return g;
  }
  function buildPlateBgGrad(ctx, c1, c2, b) {
    const g = ctx.createRadialGradient(0, 0, GYRO_GRAD_REF * 0.074, 0, 0, GYRO_GRAD_REF);
    g.addColorStop(0, rgbA(c1, 0.17 * b));
    g.addColorStop(0.68, rgbA(c2, 0.05 * b));
    g.addColorStop(1, rgbA(c1, 0));
    return g;
  }
  function buildBloomGrad(ctx, c1, core, hi) {
    const g = ctx.createRadialGradient(0, 0, 0, 0, 0, GYRO_GRAD_REF);
    g.addColorStop(0, rgbA(core, hi * 0.44));
    g.addColorStop(0.45, rgbA(c1, hi * 0.32));
    g.addColorStop(1, rgbA(c1, 0));
    return g;
  }

  function drawGyroElectron(ctx, x, y, r, col, core, coreHex, alpha, glowMul) {
    const a = Math.max(0.05, Math.min(1, alpha));
    const sprite = getGyroDotSprite(col, core, coreHex);
    if (sprite && typeof ctx.drawImage === 'function') {
      const rad = r * glowMul;
      const prevA = ctx.globalAlpha;
      ctx.globalAlpha = a;
      ctx.drawImage(sprite, x - rad, y - rad, rad * 2, rad * 2);
      ctx.globalAlpha = prevA;
      return;
    }
    ctx.save();
    ctx.globalAlpha = a;
    const rad = r * glowMul;
    if (!fillScaledGyroRadial(ctx, `eg|${col[0]},${col[1]},${col[2]}|${coreHex}`, x, y, rad, buildElectronGrad, col, core)) {
      const g = getGyroCtxGrad(ctx, `eg|${col[0]},${col[1]},${col[2]}|${coreHex}|${Math.round(rad)}`, (c) => {
        const gr = c.createRadialGradient(x, y, 0, x, y, rad);
        gr.addColorStop(0, rgbA(core, 0.96));
        gr.addColorStop(0.38, rgbA(col, 0.72));
        gr.addColorStop(1, rgbA(col, 0));
        return gr;
      });
      ctx.fillStyle = g;
      ctx.beginPath();
      ctx.arc(x, y, rad, 0, Math.PI * 2);
      ctx.fill();
    }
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

  function strokeGyroRingHalf(ctx, cx, cy, r, cosX, sinX, cosZ, sinZ, ringSteps, stepAng, isFront, strokeStyle, lineWidth) {
    ctx.beginPath();
    let prevX = 0, prevY = 0, prevZ = 0;
    for (let k = 0; k <= ringSteps; k++) {
      const ang = k * stepAng;
      const x0 = r * Math.cos(ang), y0 = r * Math.sin(ang);
      const y1 = y0 * cosX, z1 = y0 * sinX;
      const px = cx + x0 * cosZ - y1 * sinZ, py = cy + x0 * sinZ + y1 * cosZ;
      if (k > 0 && (isFront ? (prevZ + z1) >= 0 : (prevZ + z1) < 0)) { ctx.moveTo(prevX, prevY); ctx.lineTo(px, py); }
      prevX = px; prevY = py; prevZ = z1;
    }
    ctx.strokeStyle = strokeStyle;
    ctx.lineWidth = lineWidth;
    ctx.stroke();
  }

  function drawGyroTrails(ctx, ptCount, b, isFront) {
    const aMul = isFront ? 0.52 : 0.28;
    const dOff = isFront ? 0.5 : 0.4;
    const dSpan = isFront ? 0.5 : 0.6;
    const wMin = isFront ? 0.65 : 0.55;
    const wOff = isFront ? 0.78 : 0.65;
    const wSpan = isFront ? 0.42 : 0.35;
    for (let i = 0; i < ptCount; i++) {
      const pt = gyroPtPool[i];
      if (!isFront && pt.z >= 0) break;
      if ((isFront && pt.z < 0) || !pt.hasTrail) continue;
      const depth = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5;
      ctx.beginPath();
      ctx.moveTo(pt.x, pt.y);
      ctx.lineTo(pt.tx, pt.ty);
      ctx.strokeStyle = rgbA(pt.col, aMul * pt.lum * (dOff + depth * dSpan) * b);
      ctx.lineWidth = Math.max(wMin, pt.baseDot * (wOff + depth * wSpan));
      ctx.stroke();
    }
  }
  function drawGyroDots(ctx, ptCount, core, coreHex, pAlphaMul, haloBoost, isFront) {
    for (let i = 0; i < ptCount; i++) {
      const pt = gyroPtPool[i];
      if (!isFront && pt.z >= 0) break;
      if (isFront && pt.z < 0) continue;
      const depth = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5;
      const rad = pt.baseDot * (isFront ? (0.70 + depth * 0.56) : (0.64 + depth * 0.52));
      const alpha = pt.lum * (isFront ? (0.52 + depth * 0.48) : (0.24 + depth * 0.52)) * pAlphaMul;
      const glow = (isFront ? (2.35 + depth * 0.85) : 2.0) * haloBoost;
      drawGyroElectron(ctx, pt.x, pt.y, rad, pt.col, core, coreHex, alpha, glow);
    }
  }
  const gyroPtPool = [];
  function drawGyroElement(ctx, s, spec, t, isLight, brightArg, sharedT) {
    const b = Math.max(0.2, Math.min(2.0, Number(brightArg) > 0 ? Number(brightArg) : getPlasmaBrightnessFactor()));
    const st = sharedT !== undefined ? sharedT : t;
    if (spec.cathedral) {
      if (N._graphCathedral?.draw?.(ctx, s, spec.key, st, isLight, b)) {
        if (spec.isNext) N._graphCathedral.drawCornerFold(ctx, s, liftPlasmaRgb(spec.c1, b));
        return;
      }
    }
    if (spec.key === 'pro-next') {
      if (N._graphCathedral?.drawQuasar?.(ctx, s, st, isLight, b)) {
        if (spec.isNext) N._graphCathedral.drawCornerFold(ctx, s, [251, 191, 36]);
        return;
      }
    }
    if (spec.celestial) {
      const drew = Boolean(N._graphCelestial?.draw?.(ctx, s, spec.key, st, t, isLight, b))
        || Boolean(!N._graphCelestial?.draw && N.celestial?.draw?.(ctx, spec.key, s, st, isLight, b));
      if (drew) {
        if (spec.isNext) N._graphCathedral?.drawCornerFold?.(ctx, s, liftPlasmaRgb(spec.c1, b));
        return;
      }
      maybeLoadCelestialChunk(spec.key);
    }
    const hi = Math.max(0, b - 1);
    const bKey = Math.round(b * 20);
    const c1 = liftPlasmaRgb(spec.c1, b);
    const c2 = liftPlasmaRgb(spec.c2, b);
    const { core, coreHex } = spec;
    const haloBoost = b <= 1 ? (0.72 + 0.28 * b) : (1 + hi * 0.32);
    const cx = s * 0.5;
    const cy = s * 0.5;

    const isLite = spec.key === 'flash-lite';
    const plate = getGyroPlateSprite(spec, s, isLight, bKey, c1, c2, b, hi);
    if (plate && typeof ctx.drawImage === 'function') {
      ctx.drawImage(plate, 0, 0, s, s);
    } else {
      const pad = s * 0.035;
      const rad = s * 0.20;
      const glowMul = isLite ? 0.65 : 1;
      ctx.save();
      gyroRoundRect(ctx, pad, pad, s - pad * 2, s - pad * 2, rad);
      ctx.fillStyle = isLight ? '#0f131d' : '#090c14';
      ctx.fill();
      if (typeof ctx.transform === 'function') {
        const sc = (s * 0.54) / GYRO_GRAD_REF;
        ctx.save();
        ctx.transform(sc, 0, 0, sc, cx, cy);
        ctx.fillStyle = getGyroCtxGrad(ctx, `pbg|${spec.key}|${bKey}`, buildPlateBgGrad, c1, c2, glowMul * b);
        ctx.fill();
        ctx.restore();
      } else {
        ctx.fillStyle = getGyroCtxGrad(ctx, `pbg|${spec.key}|${bKey}|${Math.round(s)}`, () => {
          const bgGrad = ctx.createRadialGradient(cx, cy, s * 0.04, cx, cy, s * 0.54);
          bgGrad.addColorStop(0, rgbA(c1, 0.17 * glowMul * b));
          bgGrad.addColorStop(0.68, rgbA(c2, 0.05 * glowMul * b));
          bgGrad.addColorStop(1, rgbA(c1, 0));
          return bgGrad;
        });
        ctx.fill();
      }
      ctx.lineWidth = Math.max(isLite ? 1.0 : 1.15, s * (isLite ? 0.018 : 0.025)) * (1 + hi * 0.14);
      ctx.strokeStyle = rgbA(c1, (isLite ? 0.44 : 0.68) * b);
      ctx.stroke();
      ctx.restore();
    }

    const isSmall = s <= 36;
    const isDense = spec.z >= 36;
    const ringSteps = isSmall ? 18 : 44;
    const stepAng = (Math.PI * 2) / ringSteps;
    const pAlphaMul = Math.min(1.45, b);
    const ringAlphaMul = isLite ? 0.75 : 1;

    // 1. Batched back-half orbital rings + collect particles in reusable pool
    let ptCount = 0;
    ctx.save();
    ctx.lineCap = 'round';
    for (let pi = 0; pi < spec.planes.length; pi++) {
      const pl = spec.planes[pi];
      const r = s * pl.rFrac;
      const tz = pl.tiltZ + t * pl.prec;
      const col = pl.outer ? c1 : c2;
      const cosX = Math.cos(pl.tiltX);
      const sinX = Math.sin(pl.tiltX);
      const cosZ = Math.cos(tz);
      const sinZ = Math.sin(tz);

      if (!isSmall || pl.lum >= 0.45) {
        const lw = Math.max(0.55, s * (pl.outer ? 0.012 : (isDense ? 0.006 : 0.008)));
        strokeGyroRingHalf(ctx, cx, cy, r, cosX, sinX, cosZ, sinZ, ringSteps, stepAng, false, rgbA(col, (pl.outer ? 0.16 : 0.07) * pl.lum * b * ringAlphaMul), lw * 0.85);
      }

      const outerDotFrac = pl.count <= 2 ? 0.036 : 0.026;
      const innerDotFrac = spec.z >= 50 ? 0.0125 : (spec.z >= 30 ? 0.0145 : (spec.z > 15 ? 0.017 : 0.022));
      const baseDot = Math.max(isSmall ? 0.85 : 1.15, s * (pl.outer ? outerDotFrac : innerDotFrac));
      const trailSpan = Math.min(0.56, (Math.PI * 0.82) / Math.max(pl.count, 1.5));
      const enableTrail = !isSmall || pl.lum >= 0.65;
      const dir = pl.speed >= 0 ? 1 : -1;

      for (let e = 0; e < pl.count; e++) {
        const theta = (2 * Math.PI * e) / pl.count + t * pl.speed + pi * 1.17;
        const x0 = r * Math.cos(theta);
        const y0 = r * Math.sin(theta);
        const y1 = y0 * cosX;
        const z1 = y0 * sinX;
        const px = cx + x0 * cosZ - y1 * sinZ;
        const py = cy + x0 * sinZ + y1 * cosZ;

        let slot = gyroPtPool[ptCount];
        if (!slot) {
          slot = { x: 0, y: 0, z: 0, maxR: 0, baseDot: 0, col: c1, lum: 1, tx: 0, ty: 0, hasTrail: false };
          gyroPtPool[ptCount] = slot;
        }
        slot.x = px;
        slot.y = py;
        slot.z = z1;
        slot.maxR = r;
        slot.baseDot = baseDot;
        slot.col = col;
        slot.lum = pl.lum;
        if (enableTrail) {
          const ta = theta - dir * trailSpan * 0.72;
          const tx0 = r * Math.cos(ta);
          const ty0 = r * Math.sin(ta);
          const ty1 = ty0 * cosX;
          slot.tx = cx + tx0 * cosZ - ty1 * sinZ;
          slot.ty = cy + tx0 * sinZ + ty1 * cosZ;
          slot.hasTrail = true;
        } else {
          slot.hasTrail = false;
        }
        ptCount += 1;
      }
    }
    for (let i = 1; i < ptCount; i++) {
      const cur = gyroPtPool[i];
      let j = i - 1;
      while (j >= 0 && gyroPtPool[j].z > cur.z) { gyroPtPool[j + 1] = gyroPtPool[j]; j -= 1; }
      gyroPtPool[j + 1] = cur;
    }

    // 2. Back trails + back orbital dots
    drawGyroTrails(ctx, ptCount, b, false);
    ctx.restore();
    drawGyroDots(ctx, ptCount, core, coreHex, pAlphaMul, haloBoost, false);

    // 3. Central nucleus / core
    ctx.save();
    if (b < 1) ctx.globalAlpha = 0.28 + 0.72 * b;
    if (hi > 0.01) {
      ctx.save();
      ctx.globalCompositeOperation = 'lighter';
      const bloomR = s * (0.34 + hi * 0.12);
      const hiKey = Math.round(hi * 20);
      if (!fillScaledGyroRadial(ctx, `blm|${spec.key}|${hiKey}`, cx, cy, bloomR, buildBloomGrad, c1, core, hi)) {
        ctx.fillStyle = getGyroCtxGrad(ctx, `blm|${spec.key}|${hiKey}|${Math.round(bloomR)}`, () => {
          const bloom = ctx.createRadialGradient(cx, cy, 0, cx, cy, bloomR);
          bloom.addColorStop(0, rgbA(core, hi * 0.44));
          bloom.addColorStop(0.45, rgbA(c1, hi * 0.32));
          bloom.addColorStop(1, rgbA(c1, 0));
          return bloom;
        });
        ctx.beginPath();
        ctx.arc(cx, cy, bloomR, 0, Math.PI * 2);
        ctx.fill();
      }
      ctx.restore();
    }
    drawGyroCore(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t);
    ctx.restore();

    // 4. Batched front-half orbital rings + front trails
    ctx.save();
    ctx.lineCap = 'round';
    for (let pi = 0; pi < spec.planes.length; pi++) {
      const pl = spec.planes[pi];
      if (isSmall && pl.lum < 0.45) continue;
      const r = s * pl.rFrac;
      const tz = pl.tiltZ + t * pl.prec;
      const col = pl.outer ? c1 : c2;
      const cosX = Math.cos(pl.tiltX);
      const sinX = Math.sin(pl.tiltX);
      const cosZ = Math.cos(tz);
      const sinZ = Math.sin(tz);
      const lw = Math.max(0.55, s * (pl.outer ? 0.012 : (isDense ? 0.006 : 0.008)));
      strokeGyroRingHalf(ctx, cx, cy, r, cosX, sinX, cosZ, sinZ, ringSteps, stepAng, true, rgbA(col, (pl.outer ? 0.34 : 0.15) * pl.lum * b * ringAlphaMul), lw * 1.1);
    }
    drawGyroTrails(ctx, ptCount, b, true);
    ctx.restore();

    // 5. Front orbital dots
    drawGyroDots(ctx, ptCount, core, coreHex, pAlphaMul, haloBoost, true);
    if (spec.isNext) N._graphCathedral?.drawCornerFold?.(ctx, s, c1);
  }

  const HAS_CANVAS = (() => {
    try {
      const c = typeof document !== 'undefined' && typeof document.createElement === 'function' ? document.createElement('canvas') : null;
      const ok = Boolean(c && typeof c.getContext === 'function' && c.getContext('2d'));
      zeroCanvas(c);
      return ok;
    } catch (_) { return false; }
  })();
  const isLightMode = () => {
    const theme = document.documentElement?.getAttribute?.('data-theme');
    if (theme === 'aurora') return false;
    return Boolean(theme === 'light' || document.documentElement?.classList?.contains?.('light')
      || ((!theme || theme === 'classic') && root.matchMedia?.('(prefers-color-scheme: light)').matches));
  };
  const prefersReducedMotion = () => Boolean(
    typeof root.matchMedia === 'function' && root.matchMedia('(prefers-reduced-motion: reduce)').matches
  );
  let lowPowerOverride = false;
  const detectHardwareLowPower = () => {
    if (typeof navigator === 'undefined' || !navigator) return false;
    const mem = Number(navigator.deviceMemory);
    const cores = Number(navigator.hardwareConcurrency);
    const saveData = Boolean(navigator.connection && navigator.connection.saveData);
    return Boolean((Number.isFinite(mem) && mem > 0 && mem <= 4) || (Number.isFinite(cores) && cores > 0 && cores <= 4) || saveData);
  };
  const isLowPowerMode = () => Boolean(
    lowPowerOverride
    || (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-low-power') === '1')
    || detectHardwareLowPower()
  );
  function setLowPowerMode(on = true) {
    lowPowerOverride = Boolean(on);
    const html = typeof document !== 'undefined' ? document.documentElement : null;
    if (html) {
      if (lowPowerOverride || detectHardwareLowPower()) html.setAttribute?.('data-low-power', '1');
      else html.removeAttribute?.('data-low-power');
    }
    if (lowPowerOverride) {
      stopGyroLoop();
      clearGyroReleaseTimer();
      for (const [cv, item] of [...gyroItems.entries()]) {
        if (cv.isConnected && !cv.closest?.('foreignObject')) {
          const elKey = item.spec?.key || cv.getAttribute?.('data-gyro-el') || 'ti';
          const sz = item.size || Number(cv.getAttribute?.('data-gyro-size')) || 24;
          gyroUnregisterCanvas(cv, false);
          renderStaticHtmlGyroFallback(cv, elKey, sz);
        }
      }
      for (const host of gyroOverlayHosts.values()) resetOverlayHost(host);
    }
    return isLowPowerMode();
  }
  if (detectHardwareLowPower() && typeof document !== 'undefined') {
    document.documentElement?.setAttribute?.('data-low-power', '1');
  }

  const MODAL_DIALOG_IDS = ['plan-detail', 'sw-outcome', 'confirm-dialog', 'replay'];
  const MODAL_DIALOG_OPEN_SEL = '#plan-detail, #sw-outcome, #confirm-dialog, #replay, dialog[open]';
  const detailObserved = new Map();
  let lastDetailOpen = false;
  function isPlanDetailOpen() {
    if (typeof document === 'undefined' || typeof document.getElementById !== 'function') return false;
    for (let i = 0; i < MODAL_DIALOG_IDS.length; i++) {
      const dlg = document.getElementById(MODAL_DIALOG_IDS[i]);
      if (dlg && dlg.isConnected !== false && dlg.open) return true;
    }
    if (typeof document.querySelector === 'function') {
      try {
        const anyOpen = document.querySelector('dialog[open]');
        if (anyOpen && anyOpen.isConnected !== false && anyOpen.open) return true;
      } catch (_) {}
    }
    return false;
  }

  const BLUR_PAUSE_MS = 2000;
  let hostOccluded = Boolean(
    root.sidecar?.isHostOccluded?.()
    || (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-host-occluded') === '1')
  );
  let windowBlurred = false;
  let blurPaused = false;
  let blurTimer = 0;
  const visSubscribers = new Set();
  const detailSubscribers = new Set();
  const isDocHidden = () => Boolean(typeof document !== 'undefined' && document.hidden);
  const isUiOffscreen = () => Boolean(isDocHidden() || hostOccluded);
  const isUiPaused = () => Boolean(isUiOffscreen() || blurPaused);
  let lastUiPaused = isUiPaused();
  let lastUiOffscreen = isUiOffscreen();
  if ((lastUiPaused || isPlanDetailOpen()) && typeof document !== 'undefined') document.documentElement?.setAttribute?.('data-ui-paused', '1');
  const clearBlurTimer = () => {
    if (blurTimer && typeof root.clearTimeout === 'function') root.clearTimeout(blurTimer);
    blurTimer = 0;
  };
  function syncUiPaused() {
    const hidden = isDocHidden();
    const offscreen = Boolean(hidden || hostOccluded);
    const paused = Boolean(offscreen || blurPaused);
    const uiPaused = Boolean(paused || isPlanDetailOpen());
    const html = typeof document !== 'undefined' ? document.documentElement : null;
    if (html) {
      if (uiPaused) html.setAttribute?.('data-ui-paused', '1');
      else html.removeAttribute?.('data-ui-paused');
    }
    if (paused === lastUiPaused && offscreen === lastUiOffscreen) return;
    lastUiPaused = paused;
    lastUiOffscreen = offscreen;
    const detail = { paused, hidden, occluded: hostOccluded, blurred: blurPaused };
    for (const fn of [...visSubscribers]) { try { fn(detail); } catch (_) {} }
    if (typeof root.dispatchEvent === 'function') {
      try {
        root.dispatchEvent(typeof CustomEvent === 'function'
          ? new CustomEvent('nectere:ui-visibility', { detail })
          : { type: 'nectere:ui-visibility', detail });
      } catch (_) {}
    }
  }
  if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) { windowBlurred = false; blurPaused = false; clearBlurTimer(); }
      syncUiPaused();
    });
  }
  if (typeof root.addEventListener === 'function') {
    root.addEventListener('nectere:host-visibility', (ev) => {
      const d = ev?.detail || {};
      hostOccluded = Boolean(d.hidden || d.occluded || d.visible === false);
      if (!hostOccluded) { windowBlurred = false; blurPaused = false; clearBlurTimer(); }
      syncUiPaused();
    });
    root.addEventListener('blur', () => {
      windowBlurred = true;
      if (blurPaused || hostOccluded || isDocHidden() || typeof root.setTimeout !== 'function') return;
      clearBlurTimer();
      blurTimer = root.setTimeout(() => {
        blurTimer = 0;
        if (windowBlurred) { blurPaused = true; syncUiPaused(); }
      }, BLUR_PAUSE_MS);
    });
    root.addEventListener('focus', () => {
      windowBlurred = false;
      clearBlurTimer();
      if (blurPaused) { blurPaused = false; syncUiPaused(); }
    });
  }
  const visibilityApi = {
    isPaused: isUiPaused,
    isHostOccluded: () => hostOccluded,
    isBlurred: () => blurPaused,
    isHidden: isDocHidden,
    subscribe: (fn) => (typeof fn === 'function' ? (visSubscribers.add(fn), () => visSubscribers.delete(fn)) : () => {}),
  };
  N.visibility = visibilityApi;

  function notifyDetailChange(ev) {
    const open = isPlanDetailOpen();
    if (open === lastDetailOpen && !(ev && ev.type === 'close' && !open)) return;
    lastDetailOpen = open;
    syncUiPaused();
    if (open) {
      for (const [cv, item] of gyroItems.entries()) {
        if (isGyroHidden(cv, true) && (cv.width || cv.height)) {
          zeroCanvas(cv);
          item.ctx = null;
          item.released = true;
        }
      }
      for (const host of gyroOverlayHosts.values()) {
        if (host?.canvas && isGyroHidden(host.canvas, true) && (host.w || host.h || host.canvas.width || host.canvas.height)) {
          resetOverlayHost(host);
        }
      }
    } else {
      if (!isUiOffscreen()) redrawAllGyroCanvases();
      gyroSchedule();
    }
    for (const fn of [...detailSubscribers]) { try { fn(open); } catch (_) {} }
  }
  function ensureDetailObserver() {
    if (typeof document === 'undefined' || typeof document.getElementById !== 'function') return;
    for (const [id, rec] of detailObserved.entries()) {
      if (!rec.el?.isConnected) {
        rec.mo?.disconnect?.();
        rec.el?.removeEventListener?.('close', notifyDetailChange);
        detailObserved.delete(id);
      }
    }
    for (let i = 0; i < MODAL_DIALOG_IDS.length; i++) {
      const id = MODAL_DIALOG_IDS[i];
      const dlg = document.getElementById(id);
      if (!dlg || dlg.isConnected === false || detailObserved.get(id)?.el === dlg) continue;
      let mo = null;
      if (typeof root.MutationObserver === 'function') {
        try { mo = new root.MutationObserver(notifyDetailChange); mo.observe(dlg, { attributes: true, attributeFilter: ['open'] }); } catch (_) {}
      }
      dlg.addEventListener?.('close', notifyDetailChange);
      detailObserved.set(id, { el: dlg, mo });
    }
    lastDetailOpen = isPlanDetailOpen();
    syncUiPaused();
  }
  const subscribeDetail = (fn) => {
    if (typeof fn !== 'function') return () => {};
    ensureDetailObserver();
    detailSubscribers.add(fn);
    return () => detailSubscribers.delete(fn);
  };
  N.isPlanDetailOpen = isPlanDetailOpen;
  N.graph = N.graph || {};
  N.graph.isPlanDetailOpen = isPlanDetailOpen;

  const GYRO_SESSION_SALT = Math.floor(Math.random() * 0x7fffffff);
  const GYRO_FRAME_MS = 50; // 20 FPS calm orbital cadence (~3x-6x less CPU/GC than 60-120Hz)
  const GYRO_MAX_ACTIVE = 24;
  const gyroItems = new Map();
  let gyroRaf = 0;
  let gyroTimer = 0;
  let gyroSimTime = 1.4;
  let gyroLastTs = 0;
  let gyroLastDrawTs = 0;
  let gyroDrawCount = 0;
  let gyroVisibleCount = 0;
  let gyroInTick = false;
  let gyroIO = null;
  if (typeof root.IntersectionObserver === 'function') {
    try {
      gyroIO = new root.IntersectionObserver((entries) => {
        let woke = false;
        for (let i = 0; i < entries.length; i++) {
          const ent = entries[i];
          const item = gyroItems.get(ent.target);
          if (item) {
            const was = item.inViewport;
            item.inViewport = Boolean(ent.isIntersecting);
            item.priority = effectiveGyroPriority(ent.target, item.inViewport, item.explicitPriority);
            if (item.inViewport && !was) woke = true;
          }
        }
        if (woke) gyroSchedule();
      }, { rootMargin: '64px' });
    } catch (_) {
      gyroIO = null;
    }
  }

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

  const GYRO_HIDDEN_SEL = '.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]';
  function isGyroHidden(el, detailOpenArg) {
    if (!el || typeof el.closest !== 'function') return false;
    if (el.closest(GYRO_HIDDEN_SEL)) return true;
    const ownDialog = el.closest('dialog');
    if (ownDialog && !ownDialog.open) return true;
    const detailOpen = detailOpenArg !== undefined ? detailOpenArg : isPlanDetailOpen();
    if (detailOpen && !el.closest(MODAL_DIALOG_OPEN_SEL)) return true;
    return false;
  }

  function inferGyroBasePriority(cv) {
    let p = 0;
    const node = typeof cv?.closest === 'function' ? cv.closest('[data-node-key], [data-key], [data-member]') : null;
    if (node) {
      if (node.classList?.contains?.('is-selected')) p += 1000;
      if (node.getAttribute?.('data-hover') === 'true') p += 400;
      const b = node.getAttribute?.('data-bucket') || '';
      if (b === 'running') p += 200;
      else if (b === 'failed' || b === 'blocked') p += 100;
      else if (b === 'waiting') p += 50;
      else if (b === 'ok') p += 10;
    }
    return p;
  }

  function effectiveGyroPriority(cv, inViewport, explicitPrio, detailOpenArg) {
    if (isGyroHidden(cv, detailOpenArg)) return -1000;
    const base = (typeof explicitPrio === 'number' && Number.isFinite(explicitPrio))
      ? explicitPrio : inferGyroBasePriority(cv);
    return base + (inViewport ? 500 : 0);
  }

  function renderStaticHtmlGyroFallback(cv, elKey, size) {
    if (!cv) return null;
    const s = Math.max(16, Number(size) || Number(cv.getAttribute?.('data-gyro-size')) || 24);
    const rawKey = String(elKey || cv.getAttribute?.('data-gyro-el') || 'ti').toLowerCase();
    const seed = cv.getAttribute?.('data-gyro-seed') || '';
    try { cv.width = 0; cv.height = 0; } catch (_) {}
    const parent = cv.parentNode;
    if (parent?.classList?.contains?.('el-badge')) {
      parent.classList.remove('is-gyro');
      parent.classList.add('is-gyro-static');
    }
    if (typeof document !== 'undefined' && typeof document.createElementNS === 'function' && parent && typeof parent.insertBefore === 'function') {
      const spec = resolveGyroSpec(rawKey);
      const key = spec.key;
      const c1 = rgbA(spec.c1, 0.78);
      const c2 = rgbA(spec.c2, 0.72);
      const attrs = {
        class: 'gyro-static-svg', viewBox: '0 0 24 24', width: s, height: s,
        'data-gyro-el': rawKey, 'data-gyro-size': String(s), 'data-gyro-static': 'true', 'aria-hidden': 'true',
      };
      if (seed) attrs['data-gyro-seed'] = seed;
      const svg = svgEl('svg', attrs);
      if (svg.style) {
        svg.style.display = 'block';
        svg.style.width = '100%';
        svg.style.height = '100%';
        svg.style.borderRadius = '5px';
        svg.style.pointerEvents = 'none';
      }
      if (spec.cathedral) {
        const bg = isLightMode() ? '#120e1a' : '#08060d';
        const rim = rgbA(spec.c1, 0.34);
        const core = spec.coreHex || '#fef3c7';
        const shapes = [['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: bg, stroke: rim, 'stroke-width': 0.9 }]];
        if (key === 'octagram' || key === 'star-rose') {
          shapes.push(
            ['polygon', { points: '12,3.4 14.3,9.7 20.6,12 14.3,14.3 12,20.6 9.7,14.3 3.4,12 9.7,9.7', fill: c1, stroke: '#120b18', 'stroke-width': 0.7 }],
            ['polygon', { points: '6.0,6.0 12,8.4 18.0,6.0 15.6,12 18.0,18.0 12,15.6 6.0,18.0 8.4,12', fill: c2, opacity: 0.86, stroke: '#120b18', 'stroke-width': 0.65 }],
            ['circle', { cx: 12, cy: 12, r: 2.3, fill: core }],
          );
        } else if (key === 'opus' || key === 'rose') {
          shapes.push(
            ['circle', { cx: 12, cy: 12, r: 8.2, fill: c1, stroke: c2, 'stroke-width': 0.8 }],
            ['circle', { cx: 12, cy: 12, r: 5.2, fill: c2, stroke: '#140b0e', 'stroke-width': 0.75 }],
            ['path', { d: 'M12,3.8 V20.2 M3.8,12 H20.2 M6.2,6.2 L17.8,17.8 M17.8,6.2 L6.2,17.8', stroke: '#140b0e', 'stroke-width': 0.65 }],
            ['circle', { cx: 12, cy: 12, r: 2.2, fill: core }],
          );
        } else if (key === 'lancet') {
          shapes.push(
            ['path', { d: 'M6.2,19.8 V11.4 Q6.2,5.6 12,3.2 Q17.8,5.6 17.8,11.4 V19.8 Z', fill: c1, stroke: '#140a16', 'stroke-width': 0.75 }],
            ['path', { d: 'M12,3.2 V19.8 M6.2,13.6 H17.8', stroke: '#140a16', 'stroke-width': 0.7 }],
            ['polygon', { points: '12,11.0 14.2,13.6 12,16.2 9.8,13.6', fill: '#fbbf24' }],
            ['circle', { cx: 12, cy: 8.1, r: 1.9, fill: core }],
          );
        } else if (key === 'sonnet' || key === 'trefoil') {
          shapes.push(
            ['circle', { cx: 12, cy: 8.0, r: 4.3, fill: c1, stroke: '#140b0e', 'stroke-width': 0.7 }],
            ['circle', { cx: 8.5, cy: 14.2, r: 4.3, fill: c2, stroke: '#140b0e', 'stroke-width': 0.7 }],
            ['circle', { cx: 15.5, cy: 14.2, r: 4.3, fill: c1, stroke: '#140b0e', 'stroke-width': 0.7 }],
            ['circle', { cx: 12, cy: 12.1, r: 2.2, fill: core }],
          );
        } else {
          shapes.push(
            ['circle', { cx: 12, cy: 12, r: 7.0, fill: c1, stroke: c2, 'stroke-width': 0.8 }],
            ['path', { d: 'M5.2,11.6 Q12,9.2 18.8,12.0', fill: 'none', stroke: '#0c1816', 'stroke-width': 0.7 }],
            ['path', { d: 'M5.6,14.8 Q12,12.8 18.4,15.2', fill: 'none', stroke: '#0c1816', 'stroke-width': 0.7 }],
            ['circle', { cx: 14.2, cy: 9.2, r: 1.6, fill: '#fbbf24' }],
          );
        }
        addSpecs(svg, shapes);
      } else if (key === 'pro-next') {
        addSpecs(svg, [
          ['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: isLightMode() ? '#0f111b' : '#06070e', stroke: 'rgba(245,178,52,0.34)', 'stroke-width': 0.9 }],
          ['line', { x1: 7.0, y1: 3.3, x2: 17.0, y2: 20.7, stroke: 'rgba(125,211,252,0.78)', 'stroke-width': 1.4, 'stroke-linecap': 'round' }],
          ['ellipse', { cx: 12, cy: 12, rx: 8.6, ry: 2.6, fill: 'none', stroke: '#fbbf24', 'stroke-width': 1.45, transform: 'rotate(-30 12 12)' }],
          ['circle', { cx: 12, cy: 12, r: 3.5, fill: '#04050a', stroke: '#fef08a', 'stroke-width': 0.95 }],
        ]);
      } else if (spec.celestial) {
        const bg = isLightMode() ? '#0d1220' : '#060911';
        const rim = rgbA(spec.c1, 0.30);
        const core = spec.coreHex || '#e0f2fe';
        const shapes = [['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: bg, stroke: rim, 'stroke-width': 0.9 }]];
        if (key === 'astra') {
          shapes.push(
            ['circle', { cx: 11.6, cy: 13.0, r: 2.0, fill: core }],
            ['circle', { cx: 6.2, cy: 12.2, r: 1.25, fill: c1 }],
            ['circle', { cx: 14.8, cy: 16.0, r: 1.2, fill: c1 }],
            ['circle', { cx: 15.6, cy: 10.2, r: 1.25, fill: core }],
            ['circle', { cx: 17.8, cy: 12.6, r: 1.15, fill: c2 }],
            ['circle', { cx: 17.4, cy: 8.2, r: 1.0, fill: c2 }],
          );
        } else if (key === 'sol') {
          shapes.push(
            ['ellipse', { cx: 12, cy: 12, rx: 9.2, ry: 3.1, fill: 'none', stroke: c2, 'stroke-width': 0.8, transform: 'rotate(-20 12 12)' }],
            ['circle', { cx: 12, cy: 12, r: 5.8, fill: c1 }],
            ['circle', { cx: 12, cy: 12, r: 3.8, fill: core }],
            ['circle', { cx: 18.8, cy: 10.0, r: 1.1, fill: '#38bdf8' }],
          );
        } else if (key === 'terra') {
          shapes.push(
            ['ellipse', { cx: 12, cy: 12, rx: 9.2, ry: 3.0, fill: 'none', stroke: c2, 'stroke-width': 0.85, transform: 'rotate(-25 12 12)' }],
            ['circle', { cx: 12, cy: 12, r: 6.0, fill: c1 }],
            ['circle', { cx: 10.6, cy: 11.0, r: 2.2, fill: '#2dd4bf', opacity: 0.78 }],
            ['circle', { cx: 18.4, cy: 9.2, r: 1.5, fill: '#cbd5e1' }],
          );
        } else {
          shapes.push(
            ['circle', { cx: 18.6, cy: 5.4, r: 1.8, fill: '#38bdf8' }],
            ['circle', { cx: 11.2, cy: 12.8, r: 6.4, fill: '#334155' }],
            ['path', { d: 'M11.2,6.4 A6.4,6.4 0 1,1 11.2,19.2 A4.0,6.4 0 1,0 11.2,6.4 Z', fill: core }],
          );
        }
        addSpecs(svg, shapes);
      } else {
        addSpecs(svg, [
          ['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: isLightMode() ? '#0f131d' : '#090c14', stroke: c1, 'stroke-width': 1.1 }],
          ['ellipse', { cx: 12, cy: 12, rx: 8, ry: 3.4, fill: 'none', stroke: c2, 'stroke-width': 0.9, transform: 'rotate(-32 12 12)' }],
          ['ellipse', { cx: 12, cy: 12, rx: 8, ry: 3.4, fill: 'none', stroke: c1, 'stroke-width': 0.9, transform: 'rotate(32 12 12)' }],
          ['circle', { cx: 12, cy: 12, r: 2.5, fill: spec.coreHex || '#fff3c4' }],
        ]);
      }
      if (spec.isNext) {
        const foldCol = key === 'pro-next' ? 'rgba(251,191,36,0.94)' : rgbA(spec.c1, 0.94);
        const foldShapes = [
          ['path', { d: 'M15.04,0.8 H18.4 A4.8,4.8 0 0,1 23.2,5.6 V8.96 Z', fill: foldCol, 'data-next-fold': 'true' }],
          ['line', { x1: 15.04, y1: 0.8, x2: 23.2, y2: 8.96, stroke: '#fffbeb', 'stroke-width': 0.6 }],
        ];
        if (s >= 24) {
          foldShapes.push(['path', { d: 'M19.7,3.25 H21.8 M20.75,2.2 V4.3', stroke: '#090c14', 'stroke-width': 0.85, 'stroke-linecap': 'round' }]);
        }
        addSpecs(svg, foldShapes);
      }
      parent.insertBefore(svg, cv);
      if (typeof cv.remove === 'function') cv.remove();
      else parent.removeChild?.(cv);
      return svg;
    }
    cv.setAttribute?.('data-gyro-static', 'true');
    return null;
  }

  function stopGyroLoop() {
    if (gyroRaf && typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(gyroRaf);
    if (gyroTimer && typeof root.clearTimeout === 'function') root.clearTimeout(gyroTimer);
    gyroRaf = 0;
    gyroTimer = 0;
  }

  const GYRO_HIDDEN_RELEASE_MS = 4000;
  const GYRO_OCCLUDED_RELEASE_MS = 2000;
  const gyroOverlayHosts = new Map();
  const overlayPickScratch = [];
  let gyroReleaseTimer = 0;
  const hasGyroWork = () => gyroItems.size > 0 || gyroOverlayHosts.size > 0;
  function clearGyroReleaseTimer() {
    if (gyroReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(gyroReleaseTimer);
    gyroReleaseTimer = 0;
  }
  function stopGyroRafIfEmpty() {
    if (!hasGyroWork()) stopGyroLoop();
  }

  function gyroUnregisterCanvas(cv, invokeEvict = false) {
    const item = cv ? gyroItems.get(cv) : null;
    if (!item) return;
    try { gyroIO?.unobserve?.(cv); } catch (_) {}
    try { cv.width = 0; cv.height = 0; } catch (_) {}
    if (item.host && item.host._gyroCanvas === cv) item.host._gyroCanvas = null;
    gyroItems.delete(cv);
    if (invokeEvict && typeof item.onEvict === 'function') {
      try { item.onEvict(cv, item); } catch (_) {}
    }
  }

  function gyroUnregisterSubtree(el) {
    if (!el || !gyroItems.size) return;
    if (el.tagName === 'CANVAS') {
      gyroUnregisterCanvas(el, false);
    } else {
      if (el._gyroCanvas) gyroUnregisterCanvas(el._gyroCanvas, false);
      if (el._refs?.modelPillEl?._gyroCanvas) gyroUnregisterCanvas(el._refs.modelPillEl._gyroCanvas, false);
      const isLeafNode = Boolean(el._refs && !el.classList?.contains?.('g-dock'));
      if (gyroItems.size && !isLeafNode && typeof el.querySelectorAll === 'function') {
        const list = el.querySelectorAll('.gyro-atom-canvas');
        for (let i = 0; i < list.length; i++) gyroUnregisterCanvas(list[i], false);
      }
    }
    stopGyroRafIfEmpty();
  }

  function gyroFindLowest(detailOpenArg) {
    const detailOpen = detailOpenArg !== undefined ? detailOpenArg : isPlanDetailOpen();
    let lowCv = null;
    let lowItem = null;
    for (const [cv, item] of gyroItems.entries()) {
      item.priority = effectiveGyroPriority(cv, item.inViewport, item.explicitPriority, detailOpen);
      if (!lowItem || item.priority < lowItem.priority
        || (item.priority === lowItem.priority && item.createdAt < lowItem.createdAt)) {
        lowCv = cv;
        lowItem = item;
      }
    }
    return lowCv ? { cv: lowCv, item: lowItem } : null;
  }

  function gyroPrune() {
    const now = Date.now();
    for (const [cv, item] of gyroItems.entries()) {
      if (cv.isConnected) {
        item.seenConnected = true;
      } else if (item.seenConnected || (now - item.createdAt > 1500)) {
        gyroUnregisterCanvas(cv, false);
      }
    }
    if (!hasGyroWork()) {
      clearGyroSpriteCache();
      releaseCelestial();
    }
    stopGyroRafIfEmpty();
  }

  function gyroCanAcquire(priority) {
    if (gyroItems.size < GYRO_MAX_ACTIVE) return true;
    gyroPrune();
    if (gyroItems.size < GYRO_MAX_ACTIVE) return true;
    const low = gyroFindLowest();
    return Boolean(low && priority > low.item.priority);
  }

  function ensureGyroCanvasSized(item) {
    const cv = item.cv;
    const s = item.size;
    const dpr = Math.min(Math.max(root.devicePixelRatio || 1, 1.25), s <= 36 ? 1.5 : 2);
    const px = Math.round(s * dpr);
    const resized = cv.width !== px || cv.height !== px;
    if (cv.width !== px) cv.width = px;
    if (cv.height !== px) cv.height = px;
    if (!item.ctx || item.released || resized) {
      const ctx = cv.getContext?.('2d') || null;
      if (!ctx) return null;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      item.ctx = ctx;
      item.released = false;
    }
    return item.ctx;
  }

  const GYRO_MAX_OVERLAY_PIXELS = 700000;
  function resetOverlayHost(host) {
    zeroCanvas(host.canvas);
    host.ctx = null;
    host.w = host.h = host.dpr = 0;
    host.hadContent = false;
  }

  function tickOverlayHost(host, light, bright, detailOpen) {
    const cv = host?.canvas;
    if (!cv || typeof host.entriesFn !== 'function') return 0;
    if (!cv.isConnected || isGyroHidden(cv, detailOpen)) {
      if (host.w || host.h || cv.width || cv.height) resetOverlayHost(host);
      return 0;
    }
    const entries = host.entriesFn();
    const total = Array.isArray(entries) ? entries.length : 0;
    if (!total) {
      if (host.w || host.h || cv.width || cv.height || host.hadContent) resetOverlayHost(host);
      return 0;
    }
    const parent = cv.parentElement || cv.parentNode;
    let cssW = Math.floor(cv.clientWidth || parent?.clientWidth || 0);
    let cssH = Math.floor(cv.clientHeight || parent?.clientHeight || 0);
    if (cssW < 1 || cssH < 1) {
      if (!host.cachedRect && typeof cv.getBoundingClientRect === 'function') {
        host.cachedRect = cv.getBoundingClientRect();
      }
      cssW = Math.floor(host.cachedRect?.width || 0);
      cssH = Math.floor(host.cachedRect?.height || 0);
    }
    if (cssW < 1 || cssH < 1) { resetOverlayHost(host); return 0; }
    let dpr = 1;
    if (cssW * cssH > GYRO_MAX_OVERLAY_PIXELS) {
      dpr = Math.sqrt(GYRO_MAX_OVERLAY_PIXELS / (cssW * cssH));
    }
    let pw = Math.max(1, Math.floor(cssW * dpr));
    let ph = Math.max(1, Math.floor(cssH * dpr));
    if (pw * ph > GYRO_MAX_OVERLAY_PIXELS) {
      const shrink = Math.sqrt(GYRO_MAX_OVERLAY_PIXELS / (pw * ph));
      pw = Math.max(1, Math.floor(pw * shrink));
      ph = Math.max(1, Math.floor(ph * shrink));
    }
    if (cv.width !== pw) cv.width = pw;
    if (cv.height !== ph) cv.height = ph;
    if (cv.style) {
      const wPx = `${cssW}px`;
      const hPx = `${cssH}px`;
      if (cv.style.width !== wPx) cv.style.width = wPx;
      if (cv.style.height !== hPx) cv.style.height = hPx;
    }
    if (!host.ctx) host.ctx = cv.getContext?.('2d') || null;
    const ctx = host.ctx;
    if (!ctx) return 0;
    const sx = pw / cssW;
    const sy = ph / cssH;
    host.w = cssW; host.h = cssH; host.dpr = sx;
    ctx.setTransform(sx, 0, 0, sy, 0, 0);
    ctx.clearRect(0, 0, cssW, cssH);
    let drawList = entries, count = total;
    if (total > GYRO_MAX_ACTIVE) {
      count = 0;
      for (let i = 0; i < total; i++) {
        const e = entries[i];
        if (!e) continue;
        const p = Number(e.priority) || 0;
        let j = count < GYRO_MAX_ACTIVE ? count - 1 : GYRO_MAX_ACTIVE - 2;
        if (count < GYRO_MAX_ACTIVE) count += 1;
        else if (p <= (Number(overlayPickScratch[GYRO_MAX_ACTIVE - 1].priority) || 0)) continue;
        while (j >= 0 && (Number(overlayPickScratch[j].priority) || 0) < p) { overlayPickScratch[j + 1] = overlayPickScratch[j]; j -= 1; }
        overlayPickScratch[j + 1] = e;
      }
      drawList = overlayPickScratch;
    }
    let drawn = 0;
    for (let i = 0; i < count; i++) {
      const e = drawList[i];
      if (!e) continue;
      const spec = resolveGyroSpec(e.elKey);
      const sk = String(e.seed || e.key || '');
      let v = sk ? host.variance.get(sk) : null;
      if (!v) {
        v = resolveGyroVariance(null, sk);
        if (sk) {
          if (host.variance.size >= 128) host.variance.delete(host.variance.keys().next().value);
          host.variance.set(sk, v);
        }
      }
      ctx.save();
      ctx.translate(Number(e.x) || 0, Number(e.y) || 0);
      drawGyroElement(ctx, Math.max(12, Number(e.size) || 24), spec, gyroSimTime * v.speedMul + v.tOffset, light, bright, gyroSimTime);
      ctx.restore();
      drawn += 1;
    }
    if (drawList === overlayPickScratch) for (let i = 0; i < overlayPickScratch.length; i++) overlayPickScratch[i] = null;
    host.hadContent = drawn > 0;
    return drawn;
  }

  function tickOverlay(hostKey) {
    if (!HAS_CANVAS || isUiOffscreen()) return 0;
    const light = isLightMode(), bright = getPlasmaBrightnessFactor(), detailOpen = isPlanDetailOpen();
    let drawn = 0;
    if (hostKey !== undefined) {
      const host = gyroOverlayHosts.get(String(hostKey));
      drawn = host ? tickOverlayHost(host, light, bright, detailOpen) : 0;
    } else {
      for (const host of gyroOverlayHosts.values()) drawn += tickOverlayHost(host, light, bright, detailOpen);
    }
    if (!gyroInTick && drawn > 0 && !isUiPaused()) gyroSchedule();
    return drawn;
  }

  function setOverlayHost(hostKey, canvas, entriesFn) {
    const key = String(hostKey || '');
    if (!key) return false;
    if (!canvas || typeof entriesFn !== 'function') { clearOverlayHost(key); return false; }
    const prev = gyroOverlayHosts.get(key);
    if (prev && prev.canvas === canvas) {
      prev.entriesFn = entriesFn;
      prev.cachedRect = null;
    } else {
      if (prev) {
        prev.ro?.disconnect?.();
        zeroCanvas(prev.canvas);
      }
      const hostObj = { canvas, entriesFn, ctx: null, w: 0, h: 0, dpr: 0, hadContent: false, cachedRect: null, ro: null, variance: new Map() };
      if (typeof root.ResizeObserver === 'function') {
        try {
          const ro = new root.ResizeObserver(() => { hostObj.cachedRect = null; });
          ro.observe(canvas.parentElement || canvas);
          hostObj.ro = ro;
        } catch (_) {}
      }
      gyroOverlayHosts.set(key, hostObj);
    }
    if (!isUiOffscreen()) { tickOverlay(key); if (!isUiPaused()) gyroSchedule(); }
    return true;
  }

  function clearOverlayHost(hostKey) {
    const key = String(hostKey || '');
    const prev = gyroOverlayHosts.get(key);
    if (!prev) return;
    prev.ro?.disconnect?.();
    prev.ro = null;
    prev.cachedRect = null;
    zeroCanvas(prev.canvas);
    prev.variance.clear();
    gyroOverlayHosts.delete(key);
    if (!hasGyroWork()) { clearGyroSpriteCache(); releaseCelestial(); }
    stopGyroRafIfEmpty();
  }

  function releaseGyroBuffers() {
    clearGyroReleaseTimer();
    stopGyroLoop();
    clearGyroSpriteCache();
    rgbaCache.clear();
    gyroGradCache = new WeakMap();
    releaseCelestial();
    for (const [cv, item] of [...gyroItems.entries()]) {
      if (!cv.isConnected) gyroUnregisterCanvas(cv, false);
      else { zeroCanvas(cv); item.ctx = null; item.released = true; }
    }
    for (const host of gyroOverlayHosts.values()) {
      host.cachedRect = null;
      resetOverlayHost(host);
    }
    gyroVisibleCount = 0;
  }

  let gyroFromTimer = false;
  function gyroFrameMs() {
    return isLowPowerMode() ? Math.max(GYRO_FRAME_MS, 100) : GYRO_FRAME_MS;
  }
  function gyroSchedule() {
    if (!HAS_CANVAS || gyroRaf || gyroTimer || !hasGyroWork() || prefersReducedMotion() || isUiPaused() || typeof root.requestAnimationFrame !== 'function') return;
    clearGyroReleaseTimer();
    ensureDetailObserver();
    gyroLastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
    gyroRaf = root.requestAnimationFrame(gyroTick);
  }

  function scheduleGyroNext(delayMs) {
    if (!hasGyroWork() || isUiPaused() || prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') return;
    const wait = Math.max(0, Math.round(delayMs));
    if (wait > 16 && typeof root.setTimeout === 'function') {
      if (gyroTimer) return;
      gyroTimer = root.setTimeout(() => {
        gyroTimer = 0;
        if (!gyroRaf && hasGyroWork() && !isUiPaused() && !prefersReducedMotion()) {
          gyroFromTimer = true;
          gyroRaf = root.requestAnimationFrame(gyroTick);
        }
      }, wait);
    } else if (!gyroRaf) {
      gyroRaf = root.requestAnimationFrame(gyroTick);
    }
  }

  function gyroTick(now) {
    gyroRaf = 0;
    const fromTimer = gyroFromTimer;
    gyroFromTimer = false;
    if (gyroInTick || !HAS_CANVAS || isUiPaused()) return;
    const ts = typeof now === 'number' ? now : (typeof performance !== 'undefined' ? performance.now() : Date.now());
    const frameMs = gyroFrameMs();
    if (!fromTimer && gyroLastDrawTs && (ts - gyroLastDrawTs) < frameMs - 4) {
      scheduleGyroNext(frameMs - (ts - gyroLastDrawTs));
      return;
    }
    gyroInTick = true;
    let visCount = 0;
    let hasPending = false;
    try {
      if (gyroLastTs) gyroSimTime += Math.min(0.08, Math.max(0, (ts - gyroLastTs) / 1000));
      gyroLastTs = ts;
      gyroLastDrawTs = ts;
      const light = isLightMode();
      const bright = getPlasmaBrightnessFactor();
      const wall = Date.now();
      const detailOpen = isPlanDetailOpen();
      for (const [cv, item] of gyroItems.entries()) {
        if (cv.isConnected) item.seenConnected = true;
        else if (item.seenConnected || (wall - item.createdAt > 1500)) {
          gyroUnregisterCanvas(cv, false);
          continue;
        } else {
          hasPending = true;
          continue;
        }
        if (!item.inViewport || isGyroHidden(cv, detailOpen)) {
          if (cv.width || cv.height) {
            zeroCanvas(cv);
            item.ctx = null;
            item.released = true;
          }
          continue;
        }
        if (visCount >= GYRO_MAX_ACTIVE) continue;
        const ctx = ensureGyroCanvasSized(item);
        if (!ctx) continue;
        visCount += 1;
        ctx.clearRect(0, 0, item.size, item.size);
        drawGyroElement(ctx, item.size, item.spec, gyroSimTime * item.speedMul + item.tOffset, light, bright, gyroSimTime);
      }
      for (const host of gyroOverlayHosts.values()) {
        visCount += tickOverlayHost(host, light, bright, detailOpen);
      }
      gyroVisibleCount = visCount;
      if (visCount > 0) gyroDrawCount += 1;
    } finally {
      gyroInTick = false;
    }
    if (visCount > 0 || hasPending) scheduleGyroNext(frameMs);
  }

  function registerGyroCanvas(cv, elKey, size, seedHint, opts = {}) {
    if (!HAS_CANVAS || !cv || typeof cv.getContext !== 'function') return false;
    if (!opts.allowInLowPower && isLowPowerMode()) return false;
    const prev = gyroItems.get(cv);
    const inViewport = opts.inViewport !== undefined ? Boolean(opts.inViewport) : (prev ? prev.inViewport : true);
    const explicitPriority = (typeof opts.priority === 'number' && Number.isFinite(opts.priority))
      ? opts.priority : (prev ? prev.explicitPriority : null);
    if (!prev && isGyroHidden(cv)) return false;
    const priority = effectiveGyroPriority(cv, inViewport, explicitPriority);
    if (!prev && gyroItems.size >= GYRO_MAX_ACTIVE) {
      gyroPrune();
      while (gyroItems.size >= GYRO_MAX_ACTIVE) {
        const low = gyroFindLowest();
        if (!low || priority <= low.item.priority) return false;
        gyroUnregisterCanvas(low.cv, true);
      }
    }
    const s = Math.max(16, Number(size) || Number(cv.getAttribute?.('data-gyro-size')) || 24);
    const spec = resolveGyroSpec(elKey);
    if (spec.celestial) maybeLoadCelestialChunk(spec.key);
    const variance = prev ? { tOffset: prev.tOffset, speedMul: prev.speedMul } : resolveGyroVariance(cv, seedHint);
    const item = {
      cv, ctx: null, released: false, size: s, spec,
      tOffset: variance.tOffset,
      speedMul: variance.speedMul,
      inViewport,
      explicitPriority,
      priority,
      host: opts.host || prev?.host || null,
      onEvict: opts.onEvict || prev?.onEvict || null,
      seenConnected: Boolean(cv.isConnected),
      createdAt: prev ? prev.createdAt : Date.now(),
    };
    const ctx = ensureGyroCanvasSized(item);
    if (!ctx) return false;
    gyroItems.set(cv, item);
    if (!prev && gyroIO) {
      try { gyroIO.observe(cv); } catch (_) {}
    }
    ctx.clearRect(0, 0, s, s);
    drawGyroElement(ctx, s, spec, gyroSimTime * item.speedMul + item.tOffset, isLightMode(), undefined, gyroSimTime);
    gyroSchedule();
    return true;
  }

  function promoteStaticHtmlGyro(svg) {
    const parent = svg?.parentNode;
    if (!parent || typeof parent.insertBefore !== 'function' || typeof document?.createElement !== 'function') return false;
    const elKey = svg.getAttribute('data-gyro-el');
    const size = Number(svg.getAttribute('data-gyro-size')) || 24;
    const seed = svg.getAttribute('data-gyro-seed') || '';
    const cv = document.createElement('canvas');
    cv.className = 'gyro-atom-canvas';
    cv.setAttribute('data-gyro-el', elKey);
    cv.setAttribute('data-gyro-size', String(size));
    if (seed) cv.setAttribute('data-gyro-seed', seed);
    parent.insertBefore(cv, svg);
    if (typeof svg.remove === 'function') svg.remove();
    else parent.removeChild?.(svg);
    if (registerGyroCanvas(cv, elKey, size, seed, { onEvict: (evCv) => renderStaticHtmlGyroFallback(evCv, elKey, size) })) {
      if (parent.classList?.contains?.('el-badge')) {
        parent.classList.remove('is-gyro-static');
        parent.classList.add('is-gyro');
      }
      return true;
    }
    renderStaticHtmlGyroFallback(cv, elKey, size);
    return false;
  }

  function scanGyroCanvases(scope) {
    if (!HAS_CANVAS) return;
    gyroPrune();
    const detailOpen = isPlanDetailOpen();
    for (const [cv, item] of gyroItems.entries()) {
      item.priority = effectiveGyroPriority(cv, item.inViewport, item.explicitPriority, detailOpen);
    }
    const rootEl = scope || document;
    if (rootEl && typeof rootEl.querySelectorAll === 'function') {
      const rootConnected = (typeof document !== 'undefined' && rootEl === document) || Boolean(rootEl.isConnected);
      const list = Array.from(rootEl.querySelectorAll('canvas.gyro-atom-canvas[data-gyro-el]'));
      for (let i = 0; i < list.length; i++) {
        const cv = list[i];
        if (!cv.parentNode || (rootConnected && !cv.isConnected)) continue;
        const elKey = cv.getAttribute('data-gyro-el');
        const size = Number(cv.getAttribute('data-gyro-size')) || 24;
        const ex = gyroItems.get(cv);
        if (isGyroHidden(cv, detailOpen)) {
          if (ex) ex.priority = -1000;
          continue;
        }
        if (!ex || ex.spec.rawKey !== String(elKey || '').toLowerCase() || ex.size !== size) {
          if (cv.closest?.('foreignObject')) continue;
          const ok = registerGyroCanvas(cv, elKey, size, '', {
            onEvict: (evCv) => renderStaticHtmlGyroFallback(evCv, elKey, size),
          });
          if (!ok) renderStaticHtmlGyroFallback(cv, elKey, size);
        } else {
          ex.priority = effectiveGyroPriority(cv, ex.inViewport, ex.explicitPriority, detailOpen);
        }
      }
      const statics = Array.from(rootEl.querySelectorAll('svg.gyro-static-svg[data-gyro-el]'));
      for (let i = 0; i < statics.length; i++) {
        const svg = statics[i];
        if (!svg.parentNode || (rootConnected && !svg.isConnected)) continue;
        if (isGyroHidden(svg, detailOpen)) continue;
        const prio = effectiveGyroPriority(svg, true, null, detailOpen);
        if (!gyroCanAcquire(prio)) continue;
        promoteStaticHtmlGyro(svg);
      }
    }
    gyroPrune();
    gyroSchedule();
  }

  if (HAS_CANVAS) {
    visibilityApi.subscribe(({ paused, hidden, occluded }) => {
      clearGyroReleaseTimer();
      if (paused) {
        stopGyroLoop();
        if ((hidden || occluded) && typeof root.setTimeout === 'function') {
          gyroReleaseTimer = root.setTimeout(() => {
            gyroReleaseTimer = 0;
            if (isUiOffscreen()) releaseGyroBuffers();
          }, hidden ? GYRO_HIDDEN_RELEASE_MS : GYRO_OCCLUDED_RELEASE_MS);
        }
      } else {
        if (prefersReducedMotion()) redrawAllGyroCanvases();
        gyroSchedule();
      }
    });
  }
  function redrawAllGyroCanvases() {
    if (!HAS_CANVAS || !hasGyroWork()) return;
    const light = isLightMode(), bright = getPlasmaBrightnessFactor(), detailOpen = isPlanDetailOpen();
    for (const [cv, item] of gyroItems.entries()) {
      if (!cv.isConnected || isGyroHidden(cv, detailOpen)) continue;
      const ctx = ensureGyroCanvasSized(item);
      if (!ctx) continue;
      ctx.clearRect(0, 0, item.size, item.size);
      drawGyroElement(ctx, item.size, item.spec, gyroSimTime * item.speedMul + item.tOffset, light, bright, gyroSimTime);
    }
    for (const host of gyroOverlayHosts.values()) tickOverlayHost(host, light, bright, detailOpen);
  }

  N.gyro = {
    registerCanvas: registerGyroCanvas,
    scan: scanGyroCanvases,
    prune: gyroPrune,
    redrawAll: redrawAllGyroCanvases,
    drawElement: drawGyroElement,
    releaseBuffers: releaseGyroBuffers,
    setOverlayHost,
    clearOverlayHost,
    tickOverlay,
    getStats: () => ({
      active: gyroItems.size, visible: gyroVisibleCount, draws: gyroDrawCount,
      sprites: gyroSpriteCache.size, maxActive: GYRO_MAX_ACTIVE, paused: isUiPaused(),
      overlayHosts: gyroOverlayHosts.size, poolSize: gyroPtPool.length,
    }),
  };
  function populateModelBadge(host, badge, opts = {}) {
    if (!host) return { w: 0, h: 0 };
    gyroUnregisterSubtree(host);
    host._gyroCanvas = null;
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
    const gyroBasePrio = typeof opts.gyroPriority === 'number' ? opts.gyroPriority : (isDock ? 5 : 10);
    const gyroInVis = opts.inViewport !== undefined ? Boolean(opts.inViewport) : !isDock;
    const hostHidden = isGyroHidden(host);
    const lowPower = isLowPowerMode();
    const wantOverlay = Boolean(opts.useSharedOverlay) && opts.allowGyro !== false && !hostHidden && !lowPower && isPhys && HAS_CANVAS;
    if (kind !== 'pill' && wantOverlay) {
      const wantSize = opts.size > 0 ? opts.size : 24;
      const foSize = (maxH && maxH < wantSize) ? maxH : wantSize;
      const gyroKey = (N.fmt?.resolveGyroKey ? N.fmt.resolveGyroKey(badge)
        : ((badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : (badge.key || ''))) || 'ti';
      const seed = opts.seed || badge.seed || host.closest?.('[data-key]')?.getAttribute?.('data-key') || '';
      if (kind === 'celestial' || resolveGyroSpec(gyroKey).celestial) maybeLoadCelestialChunk(gyroKey);
      host.classList?.add('is-gyro');
      return { w: foSize, h: foSize, rawW: foSize, rawH: foSize, scale: 1, overlayBadge: { elKey: gyroKey, size: foSize, seed } };
    }
    const wantGyro = opts.allowGyro !== false && !hostHidden && !lowPower && isPhys && HAS_CANVAS
      && typeof document.createElement === 'function' && gyroCanAcquire(gyroBasePrio + (gyroInVis ? 500 : 0));
    let gyroRegistered = false;
    if (kind === 'pill') {
      const txt = badge.text || N.fmt?.compactModelTag?.(badge.fullLabel, N.state?.models) || 'model';
      rawW = Math.max(isDock ? 30 : 32, Math.min(isDock ? 58 : 62, Math.round(txt.length * 7.2 + (isDock ? 10 : 12))));
      rawH = isDock ? 17 : 18;
      add('rect', { class: `${pfx}bg`, width: rawW, height: rawH, rx: isDock ? 4 : 5 });
      add('text', { class: `${pfx}text`, x: rawW / 2, y: isDock ? 12.5 : 13, 'text-anchor': 'middle' }, txt);
    } else if (wantGyro) {
      const wantSize = opts.size > 0 ? opts.size : 24;
      const foSize = (maxH && maxH < wantSize) ? maxH : wantSize;
      const gyroKey = (N.fmt?.resolveGyroKey ? N.fmt.resolveGyroKey(badge)
        : ((badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : (badge.key || ''))) || 'ti';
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
      gyroRegistered = registerGyroCanvas(cv, gyroKey, foSize, seed, {
        priority: gyroBasePrio,
        inViewport: gyroInVis,
        host,
        onEvict: opts.onGyroEvict || (() => {
          if (host.isConnected && host._gyroCanvas === null) {
            populateModelBadge(host, badge, { ...opts, allowGyro: false, onGyroEvict: null });
          }
        }),
      });
      if (gyroRegistered) {
        [rawW, rawH] = [foSize, foSize];
        host.classList?.add('is-gyro');
        host._gyroCanvas = cv;
        elems.push(fo);
      }
    }
    if (kind !== 'pill' && !gyroRegistered) {
    if (kind === 'pro-next') {
      if (isPhys) {
        add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
        add('line', { class: `${pfx}orbit`, x1: 7.0, y1: 3.3, x2: 17.0, y2: 20.7, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: 0.82 });
        ell(8.6, 2.6, -30);
        orbit(3.5, 1.0, 0.92);
        add('circle', { class: `${pfx}core`, cx: 12, cy: 12, r: 2.4, fill: '#04050a' });
      } else {
        add('polygon', { class: `${pfx}bg`, points: OCT_PTS });
        add('polygon', { class: `${pfx}sheen`, points: OCT_SHEEN, 'stroke-width': 0.75, opacity: 0.42 });
        add('path', { class: `${pfx}glyph`, d: novaPath(12, 12, 6.0, 0.27) });
      }
    } else if (kind === 'flash-next') {
      [rawW, rawH] = [isPhys ? 28 : 29, 22];
      const polyPts = isPhys ? '5.5,1.1 26.9,1.1 22.5,20.9 1.1,20.9' : '5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9';
      add('polygon', { class: `${pfx}bg`, points: polyPts });
      if (isPhys) {
        const isLite = badge.tone === 'lite';
        add('circle', { class: `${pfx}orbit`, cx: 14, cy: 11, r: isLite ? 6.4 : 7.2, 'stroke-width': isLite ? 0.75 : 0.85, 'stroke-dasharray': isLite ? 'none' : '2.4 2', opacity: isLite ? 0.56 : 0.68 });
        if (isLite) {
          add('path', { class: `${pfx}glyph`, d: boltPath(10.8, 5.8, 6.6, 10.4) });
          dot(18.6, 6.8, 1.15);
        } else {
          add('path', { class: `${pfx}glyph`, d: boltPath(9.6, 4.0, 9.0, 14.0) });
        }
      } else {
        [[5.0, 8.0, 9.4, 0.62], [3.8, 12.5, 8.4, 0.45]].forEach(([x1, y, x2, op]) => add('line', {
          class: `${pfx}orbit`, x1, y1: y, x2, y2: y, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: op,
        }));
        add('path', { class: `${pfx}glyph`, d: boltPath(10.6, 3.6, 10.2, 14.8) });
      }
    } else if (kind === 'cathedral') {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      if (!isPhys) add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 19.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      if (badge.key === 'octagram') {
        add('polygon', { class: `${pfx}glyph`, points: '12,3.4 14.3,9.7 20.6,12 14.3,14.3 12,20.6 9.7,14.3 3.4,12 9.7,9.7' });
        add('polygon', { class: `${pfx}orbit`, points: '6.0,6.0 12,8.4 18.0,6.0 15.6,12 18.0,18.0 12,15.6 6.0,18.0 8.4,12', fill: 'none', 'stroke-width': 1.0, opacity: 0.85 });
        dot(12, 12, 2.2);
      } else if (badge.key === 'opus') {
        orbit(8.0, 1.0, 0.88);
        orbit(4.9, 0.9, 0.78);
        add('path', { class: `${pfx}orbit`, d: 'M12,4.0 V20.0 M4.0,12 H20.0 M6.3,6.3 L17.7,17.7 M17.7,6.3 L6.3,17.7', 'stroke-width': 0.85, opacity: 0.78 });
        dot(12, 12, 2.3);
      } else if (badge.key === 'lancet') {
        add('path', { class: `${pfx}orbit`, d: 'M6.2,19.8 V11.4 Q6.2,5.6 12,3.2 Q17.8,5.6 17.8,11.4 V19.8 Z', fill: 'none', 'stroke-width': 1.1, opacity: 0.9 });
        add('path', { class: `${pfx}orbit`, d: 'M12,3.2 V19.8 M6.2,13.6 H17.8', 'stroke-width': 0.85, opacity: 0.75 });
        add('polygon', { class: `${pfx}glyph`, points: '12,11.0 14.2,13.6 12,16.2 9.8,13.6' });
        dot(12, 8.1, 1.85);
      } else if (badge.key === 'sonnet') {
        add('circle', { class: `${pfx}orbit`, cx: 12, cy: 8.1, r: 4.1, fill: 'none', 'stroke-width': 1.05, opacity: 0.88 });
        add('circle', { class: `${pfx}orbit`, cx: 8.6, cy: 14.1, r: 4.1, fill: 'none', 'stroke-width': 1.05, opacity: 0.88 });
        add('circle', { class: `${pfx}orbit`, cx: 15.4, cy: 14.1, r: 4.1, fill: 'none', 'stroke-width': 1.05, opacity: 0.88 });
        dot(12, 12.0, 2.2);
      } else {
        orbit(6.8, 1.05, 0.88);
        add('path', { class: `${pfx}orbit`, d: 'M5.4,11.6 Q12,9.2 18.6,12.0 M5.8,14.8 Q12,12.8 18.2,15.2', fill: 'none', 'stroke-width': 0.85, opacity: 0.78 });
        dot(14.2, 9.2, 1.65);
      }
    } else if (kind === 'celestial') {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      if (!isPhys) add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 19.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      if (badge.key === 'astra') {
        [[11.4, 13.0, 2.0], [6.2, 12.2, 1.3], [14.8, 16.0, 1.25], [15.4, 10.2, 1.3], [17.8, 12.6, 1.15], [17.4, 8.2, 0.95]]
          .forEach(([x, y, r]) => dot(x, y, r));
      } else if (badge.key === 'sol') {
        ell(9.2, 3.0, -20);
        dot(12, 12, 4.8);
        dot(19.0, 9.8, 1.25);
      } else if (badge.key === 'terra') {
        ell(9.2, 3.0, -25);
        dot(12, 12, 5.2);
        add('circle', { class: `${pfx}orbit`, cx: 12, cy: 12, r: 5.2, fill: 'none', 'stroke-width': 0.9, opacity: 0.85 });
        dot(18.6, 9.0, 1.5);
      } else {
        dot(18.4, 5.6, 1.6);
        add('path', { class: `${pfx}glyph`, d: 'M11.2,6.4 A6.2,6.2 0 1,1 11.2,18.8 A3.8,6.2 0 1,0 11.2,6.4 Z' });
        add('circle', { class: `${pfx}orbit`, cx: 11.2, cy: 12.6, r: 6.2, fill: 'none', 'stroke-width': 0.85, opacity: 0.55 });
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
    if (badge.isNext) {
      if (kind === 'flash-next') {
        const xr = isPhys ? 26.9 : 27.9;
        add('polygon', { class: `${pfx}next-fold`, points: `${(xr - 7.0).toFixed(1)},1.1 ${xr},1.1 ${(xr - 1.5).toFixed(1)},7.8`, fill: 'var(--model-accent, #fbbf24)', 'data-next-fold': 'true' });
        add('line', { x1: (xr - 7.0).toFixed(1), y1: 1.1, x2: (xr - 1.5).toFixed(1), y2: 7.8, stroke: '#fffbeb', 'stroke-width': 0.65 });
      } else if (kind === 'pro-next' && !isPhys) {
        add('polygon', { class: `${pfx}next-fold`, points: '14.2,1.1 17,1.1 22.9,7 22.9,9.8', fill: 'var(--model-accent, #fbbf24)', 'data-next-fold': 'true' });
        add('line', { x1: 14.2, y1: 1.1, x2: 22.9, y2: 9.8, stroke: '#fffbeb', 'stroke-width': 0.65 });
      } else {
        const xr = rawW - 0.6;
        add('path', { class: `${pfx}next-fold`, d: `M${(xr - 7.8).toFixed(1)},0.6 H${(xr - 5).toFixed(1)} A5,5 0 0,1 ${xr.toFixed(1)},5.6 V8.4 Z`, fill: 'var(--model-accent, #fbbf24)', 'data-next-fold': 'true' });
        add('line', { x1: (xr - 7.8).toFixed(1), y1: 0.6, x2: xr.toFixed(1), y2: 8.4, stroke: '#fffbeb', 'stroke-width': 0.6 });
        if (!useVec) add('path', { d: `M${(xr - 3.3).toFixed(1)},3.0 H${(xr - 1.3).toFixed(1)} M${(xr - 2.3).toFixed(1)},2.0 V4.0`, stroke: '#090c14', 'stroke-width': 0.85, 'stroke-linecap': 'round' });
      }
    }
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


  /* ==================== LIVING ASCII FLOW-FIELD GRAPH GRID ==================== */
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
  let initialGraphBgTexture = 'strokes';
  try {
    const savedTexInit = root.localStorage?.getItem(LA_TEX_STORAGE_KEY);
    if (savedTexInit) initialGraphBgTexture = normalizeGraphBgTexture(savedTexInit);
  } catch (_) {}

  function normalizeGraphBgTheme(raw) {
    const clean = String(raw || '').trim().toLowerCase();
    return LA_THEME_ALIASES[clean] || 'krypton';
  }

  function normalizeGraphBgTexture(raw) {
    const clean = String(raw || '').trim().toLowerCase().replace(/[\s_-]+/g, '');
    return LA_TEXTURE_ALIASES[clean] || 'strokes';
  }


  const G = (N._graphInternals = {
    isGhostBucket, setAttrs, svgEl, RECOVERY_STATUS_RANK, clearEl, addSvg, addTip, addSpecs,
    showEl, glyphIdForNode, isHotBucket, tx, mkPill, rgbA, getGyroCtxGrad, fillScaledGyroRadial,
    populateGlyphHost, HAS_CANVAS, isLightMode, prefersReducedMotion, isLowPowerMode, setLowPowerMode, getPlasmaBrightnessFactor,
    GYRO_MAX_ACTIVE, gyroPrune, gyroSchedule, gyroUnregisterSubtree, isGyroHidden, isPlanDetailOpen, ensureDetailObserver,
    isUiPaused, visibilityApi, subscribeDetail, populateModelBadge,
    LA_THEME_ALIASES,
    LA_STORAGE_KEY, LA_CHANNEL_NAME, LA_TEX_STORAGE_KEY, LA_TEX_CHANNEL_NAME, LA_TEXTURE_ORDER,
    LA_TEXTURE_ALIASES, cachedLivingAtlases, normalizeGraphBgTheme, normalizeGraphBgTexture,
    currentGraphBgTexture: initialGraphBgTexture,
  });
})(window);
