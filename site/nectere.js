'use strict';
/* ========================================================================= *
 * NECTERE — Verbatim AGY Plugin Elemental SVGs, 3D Gyro Atoms,              *
 * Living ASCII Plasma Flow-Field, and Interactive Sections 01–06.           *
 * Zero external dependencies.                                               *
 * ========================================================================= */
(() => {
  const SVG_NS = 'http://www.w3.org/2000/svg';

  const prefersReducedMotion = () => Boolean(
    typeof window.matchMedia === 'function' && window.matchMedia('(prefers-reduced-motion: reduce)').matches
  );

  // =========================================================================
  // 1. VERBATIM ELEMENT_PLASMA & MODEL CATALOG (from plugins/nectere)
  // =========================================================================
  const ELEMENT_PLASMA = {
    h:            { z: 1,  shells: [1],               colors: ['#f43f5e', '#38bdf8', '#ffe4e6'] },
    he:           { z: 2,  shells: [2],               colors: ['#fbbf24', '#fb923c', '#fef3c7'] },
    li:           { z: 3,  shells: [2, 1],            colors: ['#e11d48', '#fb7185', '#ffe4e6'] },
    b:            { z: 5,  shells: [2, 3],            colors: ['#22c55e', '#4ade80', '#dcfce7'] },
    c:            { z: 6,  shells: [2, 4],            colors: ['#2dd4bf', '#38bdf8', '#ccfbf1'] },
    ne:           { z: 10, shells: [2, 8],            colors: ['#ff5722', '#ff9800', '#fff3c4'] },
    si:           { z: 14, shells: [2, 8, 4],         colors: ['#93c5fd', '#818cf8', '#eff6ff'] },
    ar:           { z: 18, shells: [2, 8, 8],         colors: ['#a855f7', '#6366f1', '#f3e8ff'] },
    ti:           { z: 22, shells: [2, 8, 10, 2],     colors: ['#60a5fa', '#38bdf8', '#f8fafc'] },
    ga:           { z: 31, shells: [2, 8, 18, 3],     colors: ['#8b5cf6', '#c084fc', '#ede9fe'] },
    kr:           { z: 36, shells: [2, 8, 18, 8],     colors: ['#34d399', '#c084fc', '#f0fdf4'] },
    xe:           { z: 54, shells: [2, 8, 18, 18, 8], colors: ['#818cf8', '#38bdf8', '#eef2ff'] },
    'pro-next':   { z: 4,  shells: [4], core: 'nova',      colors: ['#f59e0b', '#fde047', '#fffbeb'] },
    'flash-next': { z: 5,  shells: [5], core: 'bolt',      colors: ['#fb923c', '#fde047', '#fffbeb'] },
    'flash-lite': { z: 4,  shells: [4], core: 'bolt',      colors: ['#14b8a6', '#5eead4', '#f0fdfa'] },
    '3p':         { z: 6,  shells: [6], core: 'starburst', colors: ['#e07a5f', '#f4a261', '#fff5eb'] },
    electron:     { z: 1,  shells: [1], core: 'nucleus',   colors: ['#06b6d4', '#38bdf8', '#ecfeff'] },
    gluon:        { z: 3,  shells: [3], core: 'nucleus',   colors: ['#10b981', '#38bdf8', '#ecfdf5'] },
  };

  const ELEMENT_CATALOG = [
    { key: 'h',          tone: 'h',     kind: 'element',    symbol: 'H',  atomicNum: 1,  name: 'Hydrogen',   tag: 'hydro',  role: 'Z=1 · Complex worker' },
    { key: 'ne',         tone: 'ne',    kind: 'element',    symbol: 'Ne', atomicNum: 10, name: 'Neon',       tag: 'neon',   role: 'Z=10 · Coordinator / Critical' },
    { key: 'kr',         tone: 'kr',    kind: 'element',    symbol: 'Kr', atomicNum: 36, name: 'Krypton',    tag: 'kr',     role: 'Z=36 · Default plasma grid' },
    { key: 'ti',         tone: 'ti',    kind: 'element',    symbol: 'Ti', atomicNum: 22, name: 'Titanium',   tag: 'ti',     role: 'Z=22 · Systems & integration' },
    { key: 'ar',         tone: 'ar',    kind: 'element',    symbol: 'Ar', atomicNum: 18, name: 'Argon',      tag: 'ar',     role: 'Z=18 · Sealed Accord gate' },
    { key: 'xe',         tone: 'xe',    kind: 'element',    symbol: 'Xe', atomicNum: 54, name: 'Xenon',      tag: 'xe',     role: 'Z=54 · Heavy 64c mesh track' },
    { key: 'c',          tone: 'c',     kind: 'element',    symbol: 'C',  atomicNum: 6,  name: 'Carbon',     tag: 'c',      role: 'Z=6 · Core scaffold' },
    { key: 'pro-next',   tone: 'pro',   kind: 'pro-next',   symbol: '✦',  atomicNum: '', name: 'Pro Next',   tag: 'pro',    role: 'Octagon Nova · BuildBroker' },
    { key: 'flash-next', tone: 'flash', kind: 'flash-next', symbol: '⚡', atomicNum: '', name: 'Flash Next', tag: 'flash',  role: 'Wide / Verifier sweep' },
    { key: 'flash-lite', tone: 'lite',  kind: 'flash-next', symbol: '⚡', atomicNum: '', name: 'Flash Lite', tag: 'lite',   role: 'Ultra-fast docs & triage' },
    { key: '3p',         tone: '3p',    kind: '3p',         symbol: 'Op', atomicNum: '', name: 'Opus 5.5',   tag: 'opus',   role: 'Cross-family witness (3P)' },
  ];
  const BY_KEY = Object.fromEntries(ELEMENT_CATALOG.map((x) => [x.key, x]));

  // =========================================================================
  // 2. VERBATIM SVG PATH GENERATORS (from 04_graph.js)
  // =========================================================================
  const NUM_GLYPHS_3X5 = {
    0: [7, 5, 5, 5, 7], 1: [2, 6, 2, 2, 7], 2: [7, 1, 7, 4, 7], 3: [7, 1, 7, 1, 7], 4: [5, 5, 7, 1, 1],
    5: [7, 4, 7, 1, 7], 6: [7, 4, 7, 5, 7], 7: [7, 1, 1, 1, 1], 8: [7, 5, 7, 5, 7], 9: [7, 5, 7, 1, 7],
  };
  function bitmapNumPath(numStr, startX, startY, s = 0.8) {
    let d = '';
    let cx = startX;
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
  const OCT_PTS = '7,1.1 17,1.1 22.9,7 22.9,17 17,22.9 7,22.9 1.1,17 1.1,7';
  const OCT_SHEEN = '8.1,3.2 15.9,3.2 20.8,8.1 20.8,15.9 15.9,20.8 8.1,20.8 3.2,15.9 3.2,8.1';

  function svgEl(tag, attrs = {}, txt) {
    const el = typeof document.createElementNS === 'function'
      ? document.createElementNS(SVG_NS, tag)
      : document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) if (v != null) el.setAttribute(k, String(v));
    if (txt !== undefined) el.textContent = txt;
    return el;
  }

  function glyphInner(id) {
    if (id === 'g-running') {
      return '<circle cx="6" cy="6" r="4.1" fill="none" stroke="currentColor" stroke-width="1.35" opacity="0.24"/>'
        + '<path class="glyph-spinner-arc" d="M6 1.9A4.1 4.1 0 1 1 2.2 7.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"/>'
        + '<circle class="glyph-spinner-static" cx="6" cy="6" r="1.8" fill="currentColor"/>';
    }
    if (id === 'g-superseded') {
      return '<path d="M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2" fill="none" stroke="currentColor" stroke-width="1.45" stroke-linecap="round" stroke-linejoin="round"/>'
        + '<path d="M7.1 5.8L9.5 8L7.1 10.2" fill="none" stroke="currentColor" stroke-width="1.45" stroke-linecap="round" stroke-linejoin="round"/>';
    }
    if (id === 'g-hold') {
      return '<circle cx="6" cy="6" r="4.3" fill="none" stroke="currentColor" stroke-width="1.25" opacity="0.55"/>'
        + '<line x1="4.6" y1="4.1" x2="4.6" y2="7.9" stroke="currentColor" stroke-width="1.45" stroke-linecap="round"/>'
        + '<line x1="7.4" y1="4.1" x2="7.4" y2="7.9" stroke="currentColor" stroke-width="1.45" stroke-linecap="round"/>';
    }
    return `<use width="12" height="12" href="#${id}"/>`;
  }
  function populateGlyphHost(host, glyphId) {
    host.innerHTML = '';
    if (glyphId === 'g-running') {
      host.appendChild(svgEl('circle', { cx: 6, cy: 6, r: 4.1, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.35, opacity: 0.24 }));
      host.appendChild(svgEl('path', { class: 'glyph-spinner-arc', d: 'M6 1.9A4.1 4.1 0 1 1 2.2 7.5', fill: 'none', stroke: 'currentColor', 'stroke-width': 1.6, 'stroke-linecap': 'round' }));
      host.appendChild(svgEl('circle', { class: 'glyph-spinner-static', cx: 6, cy: 6, r: 1.8, fill: 'currentColor' }));
      return;
    }
    if (glyphId === 'g-superseded') {
      const st = { fill: 'none', stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' };
      host.appendChild(svgEl('path', { ...st, d: 'M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2' }));
      host.appendChild(svgEl('path', { ...st, d: 'M7.1 5.8L9.5 8L7.1 10.2' }));
      return;
    }
    if (glyphId === 'g-hold' || glyphId === 'g-pause') {
      host.appendChild(svgEl('circle', { cx: 6, cy: 6, r: 4.3, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.25, opacity: 0.55 }));
      host.appendChild(svgEl('line', { x1: 4.6, y1: 4.1, x2: 4.6, y2: 7.9, stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round' }));
      host.appendChild(svgEl('line', { x1: 7.4, y1: 4.1, x2: 7.4, y2: 7.9, stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round' }));
      return;
    }
    // Explicit width/height required for Safari/WebKit so <symbol> does not expand to 100% of outer SVG viewport
    host.appendChild(svgEl('use', { width: 12, height: 12, href: `#${glyphId}` }));
  }
  function glyphSvg(id, size = 12) {
    return `<svg class="glyph" width="${size}" height="${size}" viewBox="0 0 12 12" aria-hidden="true">${glyphInner(id)}</svg>`;
  }

  // =========================================================================
  // 3. VERBATIM 3D GYROSCOPIC PRECESSION ENGINE (from 04_graph.js)
  // =========================================================================
  const GYRO_PLANES_PRESET = {
    h: [{ rFrac: 0.35, count: 1, tiltX: 0.98, tiltZ: -0.52, speed: 2.35, prec: 0.22, lum: 1.0, outer: true }],
    ne: [
      { rFrac: 0.175, count: 2, tiltX: 1.10, tiltZ: 0.20, speed: 3.1, prec: -0.18, lum: 0.60, outer: false },
      { rFrac: 0.365, count: 4, tiltX: 0.92, tiltZ: -0.68, speed: 1.55, prec: 0.14, lum: 1.0, outer: true },
      { rFrac: 0.365, count: 4, tiltX: 0.92, tiltZ: 0.89, speed: -1.55, prec: 0.14, lum: 1.0, outer: true },
    ],
    ti: [
      { rFrac: 0.120, count: 2, tiltX: 1.05, tiltZ: 0.0, speed: 3.6, prec: -0.20, lum: 0.38, outer: false },
      { rFrac: 0.205, count: 4, tiltX: 0.88, tiltZ: 0.55, speed: 2.35, prec: 0.12, lum: 0.50, outer: false },
      { rFrac: 0.205, count: 4, tiltX: 0.88, tiltZ: -1.02, speed: -2.35, prec: 0.12, lum: 0.50, outer: false },
      { rFrac: 0.305, count: 5, tiltX: 0.96, tiltZ: -0.45, speed: 1.65, prec: -0.10, lum: 0.76, outer: false },
      { rFrac: 0.305, count: 5, tiltX: 0.96, tiltZ: 1.12, speed: -1.65, prec: -0.10, lum: 0.76, outer: false },
      { rFrac: 0.395, count: 2, tiltX: 0.78, tiltZ: 0.28, speed: 1.15, prec: 0.16, lum: 1.0, outer: true },
    ],
    kr: [
      { rFrac: 0.110, count: 2, tiltX: 1.08, tiltZ: 0.10, speed: 3.8, prec: -0.22, lum: 0.30, outer: false },
      { rFrac: 0.190, count: 4, tiltX: 0.92, tiltZ: 0.40, speed: 2.5, prec: 0.14, lum: 0.42, outer: false },
      { rFrac: 0.190, count: 4, tiltX: 0.92, tiltZ: 0.40 + Math.PI / 2, speed: -2.5, prec: 0.14, lum: 0.42, outer: false },
      { rFrac: 0.295, count: 6, tiltX: 0.96, tiltZ: 0.0, speed: 1.65, prec: -0.10, lum: 0.68, outer: false },
      { rFrac: 0.295, count: 6, tiltX: 0.96, tiltZ: Math.PI / 3, speed: -1.65, prec: -0.10, lum: 0.68, outer: false },
      { rFrac: 0.295, count: 6, tiltX: 0.96, tiltZ: 2 * Math.PI / 3, speed: 1.65, prec: -0.10, lum: 0.68, outer: false },
      { rFrac: 0.395, count: 4, tiltX: 0.84, tiltZ: -0.58, speed: 1.15, prec: 0.13, lum: 1.0, outer: true },
      { rFrac: 0.395, count: 4, tiltX: 0.84, tiltZ: -0.58 + Math.PI / 2, speed: -1.15, prec: 0.13, lum: 1.0, outer: true },
    ],
    xe: [
      { rFrac: 0.095, count: 2, tiltX: 1.06, tiltZ: 0.15, speed: 4.1, prec: -0.24, lum: 0.24, outer: false },
      { rFrac: 0.160, count: 4, tiltX: 0.90, tiltZ: 0.35, speed: 2.8, prec: 0.15, lum: 0.32, outer: false },
      { rFrac: 0.160, count: 4, tiltX: 0.90, tiltZ: 0.35 + Math.PI / 2, speed: -2.8, prec: 0.15, lum: 0.32, outer: false },
      { rFrac: 0.235, count: 6, tiltX: 0.98, tiltZ: 0.20, speed: 2.0, prec: -0.12, lum: 0.46, outer: false },
      { rFrac: 0.235, count: 6, tiltX: 0.98, tiltZ: 0.20 + Math.PI / 3, speed: -2.0, prec: -0.12, lum: 0.46, outer: false },
      { rFrac: 0.235, count: 6, tiltX: 0.98, tiltZ: 0.20 + 2 * Math.PI / 3, speed: 2.0, prec: -0.12, lum: 0.46, outer: false },
      { rFrac: 0.320, count: 6, tiltX: 0.92, tiltZ: 0.72, speed: -1.45, prec: 0.09, lum: 0.70, outer: false },
      { rFrac: 0.320, count: 6, tiltX: 0.92, tiltZ: 0.72 + Math.PI / 3, speed: 1.45, prec: 0.09, lum: 0.70, outer: false },
      { rFrac: 0.320, count: 6, tiltX: 0.92, tiltZ: 0.72 + 2 * Math.PI / 3, speed: -1.45, prec: 0.09, lum: 0.70, outer: false },
      { rFrac: 0.405, count: 4, tiltX: 0.82, tiltZ: -0.42, speed: 1.05, prec: -0.11, lum: 1.0, outer: true },
      { rFrac: 0.405, count: 4, tiltX: 0.82, tiltZ: -0.42 + Math.PI / 2, speed: -1.05, prec: -0.11, lum: 1.0, outer: true },
    ],
    'pro-next': [
      { rFrac: 0.37, count: 2, tiltX: 0.94, tiltZ: -0.78, speed: 2.2, prec: 0.16, lum: 1.0, outer: true },
      { rFrac: 0.37, count: 2, tiltX: 0.94, tiltZ: 0.78, speed: -2.2, prec: -0.16, lum: 1.0, outer: true },
    ],
    'flash-next': [
      { rFrac: 0.27, count: 2, tiltX: 1.04, tiltZ: 0.42, speed: -3.2, prec: -0.22, lum: 0.68, outer: false },
      { rFrac: 0.38, count: 3, tiltX: 0.86, tiltZ: -0.46, speed: 4.4, prec: 0.28, lum: 1.0, outer: true },
    ],
    'flash-lite': [
      { rFrac: 0.27, count: 2, tiltX: 1.02, tiltZ: 0.40, speed: -3.0, prec: -0.20, lum: 0.68, outer: false },
      { rFrac: 0.38, count: 2, tiltX: 0.86, tiltZ: -0.46, speed: 4.1, prec: 0.25, lum: 1.0, outer: true },
    ],
    '3p': [
      { rFrac: 0.365, count: 3, tiltX: 0.90, tiltZ: -0.52, speed: 1.75, prec: 0.14, lum: 1.0, outer: true },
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
      const n = Math.max(1, arr[i] || 1);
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
        out.push({ rFrac, count: cnt, tiltX, tiltZ: baseZ + (p * Math.PI) / k, speed: (p % 2 === 0 ? 1 : -1) * baseSpd, prec, lum, outer });
      }
    }
    return out;
  }

  const hexRgb = (hex) => {
    const h = String(hex || '#60a5fa').replace('#', '');
    return [parseInt(h.slice(0, 2), 16) || 96, parseInt(h.slice(2, 4), 16) || 165, parseInt(h.slice(4, 6), 16) || 250];
  };
  const rgbA = (rgb, a) => `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${Math.max(0, Math.min(1, a)).toFixed(3)})`;
  const gyroSpecCache = new Map();
  function resolveGyroSpec(elKey) {
    const key = String(elKey || '').toLowerCase();
    if (gyroSpecCache.has(key)) return gyroSpecCache.get(key);
    const plasma = ELEMENT_PLASMA[key] || ELEMENT_PLASMA.ti;
    const [c1Hex, c2Hex, coreHex] = plasma.colors;
    const spec = {
      key,
      z: plasma.z || 10,
      coreType: plasma.core || 'nucleus',
      c1: hexRgb(c1Hex),
      c2: hexRgb(c2Hex),
      core: hexRgb(coreHex),
      coreHex,
      planes: GYRO_PLANES_PRESET[key] || buildGyroPlanes(plasma.shells),
    };
    gyroSpecCache.set(key, spec);
    return spec;
  }
  function gyroProject(r, theta, tiltX, tiltZ) {
    const x0 = r * Math.cos(theta), y0 = r * Math.sin(theta);
    const y1 = y0 * Math.cos(tiltX), z1 = y0 * Math.sin(tiltX);
    return { x: x0 * Math.cos(tiltZ) - y1 * Math.sin(tiltZ), y: x0 * Math.sin(tiltZ) + y1 * Math.cos(tiltZ), z: z1 };
  }
  function gyroRoundRect(ctx, x, y, w, h, r) {
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') { ctx.roundRect(x, y, w, h, r); return; }
    const rr = Math.min(r, w / 2, h / 2);
    ctx.moveTo(x + rr, y); ctx.arcTo(x + w, y, x + w, y + h, rr); ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr); ctx.arcTo(x, y, x + w, y, rr); ctx.closePath();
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
  function drawGyroElectron(ctx, x, y, r, col, core, coreHex, alpha, glowMul) {
    ctx.save(); ctx.globalAlpha = Math.max(0.05, Math.min(1, alpha));
    const g = ctx.createRadialGradient(x, y, 0, x, y, r * glowMul);
    g.addColorStop(0, rgbA(core, 0.96)); g.addColorStop(0.38, rgbA(col, 0.72)); g.addColorStop(1, rgbA(col, 0));
    ctx.fillStyle = g; ctx.beginPath(); ctx.arc(x, y, r * glowMul, 0, Math.PI * 2); ctx.fill();
    ctx.fillStyle = coreHex; ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
    ctx.restore();
  }
  function drawGyroElement(ctx, s, spec, t, b) {
    const hi = Math.max(0, b - 1);
    const c1 = liftPlasmaRgb(spec.c1, b), c2 = liftPlasmaRgb(spec.c2, b);
    const { core, coreHex } = spec;
    const haloBoost = b <= 1 ? (0.72 + 0.28 * b) : (1 + hi * 0.32);
    const [cx, cy, pad, rad] = [s / 2, s / 2, s * 0.035, s * 0.20];

    ctx.save();
    gyroRoundRect(ctx, pad, pad, s - pad * 2, s - pad * 2, rad);
    ctx.fillStyle = '#090c14'; ctx.fill();
    const bgGrad = ctx.createRadialGradient(cx, cy, s * 0.04, cx, cy, s * 0.54);
    bgGrad.addColorStop(0, rgbA(c1, 0.17 * b)); bgGrad.addColorStop(0.68, rgbA(c2, 0.05 * b)); bgGrad.addColorStop(1, rgbA(c1, 0));
    ctx.fillStyle = bgGrad; ctx.fill();
    ctx.lineWidth = Math.max(1.15, s * 0.025) * (1 + hi * 0.14);
    ctx.strokeStyle = rgbA(c1, 0.68 * b); ctx.stroke();
    ctx.restore();

    const isSmall = s <= 36, isDense = spec.z >= 36;
    const backRings = [], frontRings = [], particles = [], trails = [];
    for (let pi = 0; pi < spec.planes.length; pi++) {
      const pl = spec.planes[pi];
      const r = s * pl.rFrac, tz = pl.tiltZ + t * pl.prec, col = pl.outer ? c1 : c2;
      if (!isSmall || pl.lum >= 0.45) {
        const ringSteps = isSmall ? 26 : 52;
        const pts = [];
        for (let k = 0; k <= ringSteps; k++) pts.push(gyroProject(r, (2 * Math.PI * k) / ringSteps, pl.tiltX, tz));
        const lw = Math.max(0.55, s * (pl.outer ? 0.012 : (isDense ? 0.006 : 0.008)));
        for (let k = 0; k < ringSteps; k++) {
          const a = pts[k], bp = pts[k + 1];
          const seg = { x1: cx + a.x, y1: cy + a.y, x2: cx + bp.x, y2: cy + bp.y, col, lw, lum: pl.lum, outer: pl.outer };
          if ((a.z + bp.z) * 0.5 < 0) backRings.push(seg); else frontRings.push(seg);
        }
      }
      const outerDotFrac = pl.count <= 2 ? 0.036 : 0.026;
      const innerDotFrac = spec.z >= 50 ? 0.0125 : (spec.z >= 30 ? 0.0145 : (spec.z > 15 ? 0.017 : 0.022));
      const baseDot = Math.max(isSmall ? 0.85 : 1.15, s * (pl.outer ? outerDotFrac : innerDotFrac));
      const trailSpan = Math.min(0.56, (Math.PI * 0.82) / Math.max(pl.count, 1.5));
      const trailSteps = isSmall ? 3 : 6;
      const enableTrail = !isSmall || pl.lum >= 0.65;
      for (let e = 0; e < pl.count; e++) {
        const theta = (2 * Math.PI * e) / pl.count + t * pl.speed + pi * 1.17;
        const pt = gyroProject(r, theta, pl.tiltX, tz);
        particles.push({ x: cx + pt.x, y: cy + pt.y, z: pt.z, maxR: r, baseDot, col, lum: pl.lum });
        if (enableTrail) {
          const dir = pl.speed >= 0 ? 1 : -1;
          for (let ts = 0; ts < trailSteps; ts++) {
            const f0 = ts / trailSteps, f1 = (ts + 1) / trailSteps;
            const p0 = gyroProject(r, theta - dir * trailSpan * f0, pl.tiltX, tz);
            const p1 = gyroProject(r, theta - dir * trailSpan * f1, pl.tiltX, tz);
            trails.push({ x1: cx + p0.x, y1: cy + p0.y, x2: cx + p1.x, y2: cy + p1.y, z: (p0.z + p1.z) * 0.5, maxR: r, f: f0, col, lum: pl.lum, lw: baseDot * (1.35 - f0 * 0.98) });
          }
        }
      }
    }

    ctx.save(); ctx.lineCap = 'round';
    for (const seg of backRings) { ctx.beginPath(); ctx.moveTo(seg.x1, seg.y1); ctx.lineTo(seg.x2, seg.y2); ctx.strokeStyle = rgbA(seg.col, (seg.outer ? 0.16 : 0.07) * seg.lum * b); ctx.lineWidth = seg.lw * 0.85; ctx.stroke(); }
    for (const tr of trails) { if (tr.z >= 0) continue; const d = (tr.z / Math.max(1, tr.maxR) + 1) * 0.5; ctx.beginPath(); ctx.moveTo(tr.x1, tr.y1); ctx.lineTo(tr.x2, tr.y2); ctx.strokeStyle = rgbA(tr.col, (1 - tr.f) * 0.36 * tr.lum * (0.4 + d * 0.6) * b); ctx.lineWidth = Math.max(0.55, tr.lw * (0.6 + d * 0.4)); ctx.stroke(); }
    ctx.restore();

    const pAlphaMul = Math.min(1.45, b);
    particles.sort((a, bp) => a.z - bp.z);
    for (const pt of particles) { if (pt.z >= 0) break; const d = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5; drawGyroElectron(ctx, pt.x, pt.y, pt.baseDot * (0.64 + d * 0.52), pt.col, core, coreHex, pt.lum * (0.24 + d * 0.52) * pAlphaMul, 2.0 * haloBoost); }

    ctx.save();
    if (b < 1) ctx.globalAlpha = 0.28 + 0.72 * b;
    if (spec.coreType === 'nova') {
      const r = s * (0.21 + 0.012 * Math.sin(t * 2.4)), d = r * 0.27 * Math.SQRT1_2;
      const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, r * 2.1); halo.addColorStop(0, rgbA(core, 0.94)); halo.addColorStop(0.4, rgbA(c2, 0.54)); halo.addColorStop(1, rgbA(c1, 0));
      ctx.fillStyle = halo; ctx.beginPath(); ctx.arc(cx, cy, r * 2.1, 0, Math.PI * 2); ctx.fill();
      ctx.beginPath(); ctx.moveTo(cx, cy - r); ctx.lineTo(cx + d, cy - d); ctx.lineTo(cx + r, cy); ctx.lineTo(cx + d, cy + d); ctx.lineTo(cx, cy + r); ctx.lineTo(cx - d, cy + d); ctx.lineTo(cx - r, cy); ctx.lineTo(cx - d, cy - d); ctx.closePath();
      ctx.fillStyle = coreHex; ctx.fill();
    } else if (spec.coreType === 'bolt') {
      const [w, h] = [s * 0.36, s * 0.56], [x0, y0] = [cx - w * 0.5, cy - h * 0.5];
      const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, s * 0.36); halo.addColorStop(0, rgbA(core, 0.9)); halo.addColorStop(0.45, rgbA(c2, 0.5)); halo.addColorStop(1, rgbA(c1, 0));
      ctx.fillStyle = halo; ctx.beginPath(); ctx.arc(cx, cy, s * 0.36, 0, Math.PI * 2); ctx.fill();
      ctx.beginPath(); ctx.moveTo(x0 + 0.58 * w, y0); ctx.lineTo(x0, y0 + 0.56 * h); ctx.lineTo(x0 + 0.45 * w, y0 + 0.56 * h); ctx.lineTo(x0 + 0.36 * w, y0 + h); ctx.lineTo(x0 + w, y0 + 0.42 * h); ctx.lineTo(x0 + 0.54 * w, y0 + 0.42 * h); ctx.closePath();
      ctx.fillStyle = coreHex; ctx.fill();
    } else if (spec.coreType === 'starburst') {
      const r = s * 0.20, rot = t * 0.32;
      ctx.lineCap = 'round';
      for (let i = 0; i < 3; i++) {
        const a = rot + (i * Math.PI) / 3, dx = Math.cos(a) * r, dy = Math.sin(a) * r;
        ctx.beginPath(); ctx.moveTo(cx - dx, cy - dy); ctx.lineTo(cx + dx, cy + dy);
        ctx.lineWidth = Math.max(1.5, s * 0.072); ctx.strokeStyle = rgbA(c1, 0.88); ctx.stroke();
        ctx.lineWidth = Math.max(0.85, s * 0.036); ctx.strokeStyle = coreHex; ctx.stroke();
      }
      ctx.fillStyle = coreHex; ctx.beginPath(); ctx.arc(cx, cy, Math.max(1.3, s * 0.056), 0, Math.PI * 2); ctx.fill();
    } else {
      const r = Math.max(2.2, s * 0.070);
      const halo = ctx.createRadialGradient(cx, cy, 0, cx, cy, r * 3.3); halo.addColorStop(0, rgbA(core, 0.94)); halo.addColorStop(0.36, rgbA(c1, 0.56)); halo.addColorStop(1, rgbA(c1, 0));
      ctx.fillStyle = halo; ctx.beginPath(); ctx.arc(cx, cy, r * 3.3, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = coreHex; ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fill();
    }
    ctx.restore();

    ctx.save(); ctx.lineCap = 'round';
    for (const seg of frontRings) { ctx.beginPath(); ctx.moveTo(seg.x1, seg.y1); ctx.lineTo(seg.x2, seg.y2); ctx.strokeStyle = rgbA(seg.col, (seg.outer ? 0.34 : 0.15) * seg.lum * b); ctx.lineWidth = seg.lw * 1.1; ctx.stroke(); }
    for (const tr of trails) { if (tr.z < 0) continue; const d = (tr.z / Math.max(1, tr.maxR) + 1) * 0.5; ctx.beginPath(); ctx.moveTo(tr.x1, tr.y1); ctx.lineTo(tr.x2, tr.y2); ctx.strokeStyle = rgbA(tr.col, (1 - tr.f) * 0.64 * tr.lum * (0.5 + d * 0.5) * b); ctx.lineWidth = Math.max(0.65, tr.lw * (0.75 + d * 0.45)); ctx.stroke(); }
    ctx.restore();

    for (const pt of particles) { if (pt.z < 0) continue; const d = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5; drawGyroElectron(ctx, pt.x, pt.y, pt.baseDot * (0.70 + d * 0.56), pt.col, core, coreHex, pt.lum * (0.52 + d * 0.48) * pAlphaMul, (2.35 + d * 0.85) * haloBoost); }
  }

  const HAS_CANVAS = (() => {
    try {
      const c = typeof document !== 'undefined' && typeof document.createElement === 'function' ? document.createElement('canvas') : null;
      return Boolean(c && typeof c.getContext === 'function' && c.getContext('2d'));
    } catch (_) { return false; }
  })();

  const uiState = {
    pack: 'elements',
    bg: 'krypton',
    brightness: 100,
    prog: 'breakout',
    heroMode: 'live',
    heroOrient: 'TD',
    selectedNodeId: 'shards',
    nc3Mode: 'shared',
    nc3Step: 1,
    nc4Live: true,
    nc4Policy: 'auto_resource',
    nc4HeavySim: false,
    nc1Scenario: 'clean',
    nc5Card: 'swarm',
  };

  const gyroItems = new Map();
  let gyroTime = 1.4, gyroLast = 0, gyroRaf = 0;

  function registerGyro(cv, elKey, size, seed = 1) {
    if (!HAS_CANVAS || !cv || typeof cv.getContext !== 'function') return;
    const dpr = Math.min(Math.max(window.devicePixelRatio || 1, 2), 2.5);
    cv.width = Math.round(size * dpr);
    cv.height = Math.round(size * dpr);
    cv.style.width = `${size}px`;
    cv.style.height = `${size}px`;
    const ctx = cv.getContext('2d');
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const spec = resolveGyroSpec(elKey);
    const item = { ctx, size, spec, tOffset: seed * 7.3, speedMul: 0.9 + ((seed * 17) % 10) * 0.025 };
    gyroItems.set(cv, item);
    drawGyroElement(ctx, size, spec, gyroTime * item.speedMul + item.tOffset, uiState.brightness / 100);
    if (!gyroRaf && !prefersReducedMotion() && typeof window.requestAnimationFrame === 'function') {
      gyroRaf = window.requestAnimationFrame(tickGyro);
    }
  }
  function tickGyro(now) {
    gyroRaf = 0;
    if (gyroLast) gyroTime += Math.min(0.05, Math.max(0, (now - gyroLast) / 1000));
    gyroLast = now;
    const b = uiState.brightness / 100;
    for (const [cv, item] of gyroItems.entries()) {
      if (!cv.isConnected) { gyroItems.delete(cv); continue; }
      item.ctx.clearRect(0, 0, item.size, item.size);
      drawGyroElement(item.ctx, item.size, item.spec, gyroTime * item.speedMul + item.tOffset, b);
    }
    if (gyroItems.size && !document.hidden && !prefersReducedMotion() && typeof window.requestAnimationFrame === 'function') {
      gyroRaf = window.requestAnimationFrame(tickGyro);
    }
  }
  function redrawAllGyros() {
    const b = uiState.brightness / 100;
    for (const [cv, item] of gyroItems.entries()) {
      if (!cv.isConnected) { gyroItems.delete(cv); continue; }
      item.ctx.clearRect(0, 0, item.size, item.size);
      drawGyroElement(item.ctx, item.size, item.spec, gyroTime * item.speedMul + item.tOffset, b);
    }
  }
  if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden && gyroItems.size && !gyroRaf && !prefersReducedMotion() && typeof window.requestAnimationFrame === 'function') {
        gyroLast = 0;
        gyroRaf = window.requestAnimationFrame(tickGyro);
      }
    });
  }

  // =========================================================================
  // 4. VERBATIM MODEL BADGE RENDERER (SVG Group + Standalone DOM Chip)
  // =========================================================================
  function populateBadgeG(host, item, pack, size = 24, seed = 1) {
    host.innerHTML = '';
    host.classList.remove('is-gyro');
    host.setAttribute('data-model-tone', item.tone);
    const add = (t, a, txt) => host.appendChild(svgEl(t, a, txt));

    if (pack === 'text') {
      const txt = item.tag;
      const w = Math.max(36, Math.round(txt.length * 7.2 + 12));
      add('rect', { class: 'node-model-bg', width: w, height: 18, rx: 5 });
      add('text', { class: 'node-model-text', x: w / 2, y: 12.8, 'text-anchor': 'middle' }, txt);
      return { w, h: 18 };
    }
    if (pack === 'physics' && HAS_CANVAS) {
      host.classList.add('is-gyro');
      const fo = svgEl('foreignObject', { class: 'gyro-fo', x: 0, y: 0, width: size, height: size });
      const cv = document.createElement('canvas');
      cv.className = 'gyro-atom-canvas';
      fo.appendChild(cv);
      host.appendChild(fo);
      registerGyro(cv, item.key, size, seed);
      return { w: size, h: size };
    }
    if (pack === 'physics') {
      // Pure SVG Bohr orbital fallback (when canvas unavailable)
      add('rect', { class: 'node-model-bg', x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      add('circle', { class: 'node-model-orbit', cx: 12, cy: 12, r: 7.4, 'stroke-width': 0.95, opacity: 0.78 });
      add('circle', { class: 'node-model-glyph', cx: 12, cy: 12, r: 2.3 });
      add('circle', { class: 'node-model-glyph', cx: 17.2, cy: 6.8, r: 1.6 });
      return { w: 24, h: 24 };
    }

    // Elements SVG Pack (verbatim 04_graph.js geometry)
    let rawW = 24, rawH = 24;
    if (item.kind === 'pro-next') {
      add('polygon', { class: 'node-model-bg', points: OCT_PTS });
      add('polygon', { class: 'node-model-sheen', points: OCT_SHEEN, 'stroke-width': 0.75, opacity: 0.42 });
      add('path', { class: 'node-model-glyph', d: novaPath(12, 12, 6.0, 0.27) });
    } else if (item.kind === 'flash-next') {
      rawW = 29; rawH = 22;
      add('polygon', { class: 'node-model-bg', points: '5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9' });
      [[5.0, 8.0, 9.4, 0.62], [3.8, 12.5, 8.4, 0.45]].forEach(([x1, y, x2, op]) =>
        add('line', { class: 'node-model-orbit', x1, y1: y, x2, y2: y, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: op }));
      add('path', { class: 'node-model-glyph', d: boltPath(10.6, 3.6, 10.2, 14.8) });
    } else if (item.kind === '3p') {
      rawW = 26;
      add('rect', { class: 'node-model-bg', x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
      add('rect', { class: 'node-model-sheen', x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      add('path', { class: 'node-model-orbit', d: 'M5.4,3.3 V7.5 M3.58,4.35 L7.22,6.45 M7.22,4.35 L3.58,6.45', 'stroke-width': 0.95, 'stroke-linecap': 'round', opacity: 0.85 });
      add('text', { class: 'node-model-symbol', x: 13.6, y: 17.8, 'text-anchor': 'middle' }, item.symbol);
    } else {
      rawW = 26;
      add('rect', { class: 'node-model-bg', x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
      add('rect', { class: 'node-model-sheen', x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      const numPath = bitmapNumPath(item.atomicNum, 3.3, 3.1, 0.8);
      if (numPath) add('path', { class: 'node-model-num', d: numPath });
      add('text', { class: 'node-model-symbol', x: 13.6, y: 17.8, 'text-anchor': 'middle' }, item.symbol);
    }
    return { w: rawW, h: rawH };
  }

  function createHtmlBadge(elKey, pack, size = 30, seed = 1) {
    const item = BY_KEY[elKey] || BY_KEY.h;
    if (pack === 'physics' && HAS_CANVAS) {
      const wrap = document.createElement('div');
      wrap.className = 'node-model-pill is-gyro';
      wrap.setAttribute('data-model-tone', item.tone);
      const cv = document.createElement('canvas');
      cv.className = 'gyro-atom-canvas';
      wrap.appendChild(cv);
      registerGyro(cv, item.key, size, seed);
      return wrap;
    }
    const isText = pack === 'text';
    const vw = isText ? 48 : 30;
    const vh = isText ? 20 : 24;
    const svg = svgEl('svg', { width: isText ? 48 : Math.round(size * 1.15), height: isText ? 20 : size, viewBox: `0 0 ${vw} ${vh}`, overflow: 'visible', 'aria-hidden': 'true' });
    const g = svgEl('g', { class: 'node-model-pill', transform: isText ? 'translate(1,1)' : '' });
    populateBadgeG(g, item, pack, size, seed);
    svg.appendChild(g);
    return svg;
  }

  // =========================================================================
  // 5. VERBATIM LIVING ASCII FLOW-FIELD GRAPH GRID (WebGL + 2D fallback from 04_graph.js)
  // =========================================================================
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
    krypton:  { id: 'krypton',  elKey: 'kr', label: 'Krypton',  hue: '#34d399', colors: ['#34d399', '#c084fc', '#f0fdf4'] },
    hydrogen: { id: 'hydrogen', elKey: 'h',  label: 'Hydrogen', hue: '#f43f5e', colors: ['#f43f5e', '#38bdf8', '#ffe4e6'] },
    neon:     { id: 'neon',     elKey: 'ne', label: 'Neon',     hue: '#ff5722', colors: ['#ff5722', '#ff9800', '#fff3c4'] },
    titanium: { id: 'titanium', elKey: 'ti', label: 'Titanium', hue: '#60a5fa', colors: ['#60a5fa', '#38bdf8', '#f8fafc'] },
    argon:    { id: 'argon',    elKey: 'ar', label: 'Argon',    hue: '#a855f7', colors: ['#a855f7', '#6366f1', '#f3e8ff'] },
    off:      { id: 'off',      elKey: '',   label: 'Off',      hue: '#4f8cff', colors: null },
  };
  const LA_THEME_ALIASES = {
    kr: 'krypton', krypton: 'krypton',
    h: 'hydrogen', hydrogen: 'hydrogen',
    ne: 'neon', neon: 'neon',
    ti: 'titanium', titanium: 'titanium',
    ar: 'argon', argon: 'argon',
    off: 'off', static: 'off', none: 'off',
  };
  let cachedLivingAtlas = null;

  function normalizeGraphBgTheme(raw) {
    const clean = String(raw || '').trim().toLowerCase();
    return LA_THEME_ALIASES[clean] || 'krypton';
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
      if (typeof window.getComputedStyle !== 'function' || !el) return fallback;
      const probe = el._laProbe || (() => {
        const d = document.createElement('span');
        d.style.cssText = 'position:absolute;width:0;height:0;visibility:hidden;pointer-events:none;';
        el.appendChild(d);
        el._laProbe = d;
        return d;
      })();
      probe.style.color = `var(${varName})`;
      const col = window.getComputedStyle(probe).color;
      return parseCssRgb(col, fallback);
    } catch (_) {
      return fallback;
    }
  }

  function resolveElementSpectrum(themeId) {
    const entry = LA_THEMES[normalizeGraphBgTheme(themeId)] || LA_THEMES.krypton;
    if (!entry.colors) return null;
    const live = entry.elKey && ELEMENT_PLASMA[entry.elKey]?.colors;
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

  function getLivingAsciiAtlas() {
    if (cachedLivingAtlas) return cachedLivingAtlas;
    const glyphs = [];
    for (let i = 0; i < LA_RAMP.length; i++) {
      glyphs.push(LA_FONT5X7[LA_RAMP[i]].slice().reverse());
    }
    for (let w = 0; w < LA_WEIGHTS.length; w++) {
      for (let b = 0; b < LA_BINS; b++) {
        glyphs.push(laFitStroke((b / LA_BINS) * Math.PI, LA_WEIGHTS[w][0], LA_WEIGHTS[w][1]));
      }
    }
    const count = glyphs.length;
    const width = LA_CELL_W * count;
    const data = new Uint8Array(width * LA_CELL_H * 4);
    const covers = new Float32Array(count);
    for (let gi = 0; gi < count; gi++) {
      const g = glyphs[gi];
      const cov = Math.max(0.02, laLitCount(g) / (LA_CELL_W * LA_CELL_H));
      covers[gi] = cov;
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
    cachedLivingAtlas = { data, width, height: LA_CELL_H, count, strokes: LA_RAMP.length, glyphs, covers };
    return cachedLivingAtlas;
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

  function createLivingAsciiGrid(surface, svg) {
    const noop = {
      syncGraph() {}, onPointerMove() {}, onPointerLeave() {},
      emitPulse() {}, resize() {}, setTheme() {}, getTheme: () => 'off',
      setBrightness() {}, getBrightness: () => 100, destroy() {},
    };
    if (!HAS_CANVAS || !surface || typeof surface.insertBefore !== 'function' || typeof surface.getBoundingClientRect !== 'function') return noop;

    let theme = 'krypton';
    const canvas = document.createElement('canvas');
    canvas.className = 'living-grid-canvas';
    canvas.setAttribute('aria-hidden', 'true');
    surface.insertBefore(canvas, surface.firstChild);

    const atlas = getLivingAsciiAtlas();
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
    const initSpec = resolveElementSpectrum('krypton');
    const curPri = [...initSpec[0]];
    const curSec = [...initSpec[1]];
    const curCore = [...initSpec[2]];
    let tgtPri = [...initSpec[0]];
    let tgtSec = [...initSpec[1]];
    let tgtCore = [...initSpec[2]];
    let curBright = uiState.brightness / 100;
    let tgtBright = curBright;

    // Live synced state
    let originX = 0;
    let originY = 58;
    let zoom = 1;
    let targetWindAng = 0.62;
    let curWindAng = 0.62;
    let calmTarget = 0.08;
    let calmCur = 0.08;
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
    let activeGraphData = { nodes: [], pos: null, vbW: 960 };

    let themeCache = {
      light: false,
      baseBg: [0.082, 0.094, 0.125],
      accent: [0.31, 0.55, 1.0],
      okHue: [0.133, 0.773, 0.369],
    };

    function refreshTheme() {
      themeCache = {
        light: false,
        baseBg: resolveThemeRgb(surface, '--surface-content', [0.082, 0.094, 0.125]),
        accent: resolveThemeRgb(surface, '--accent-primary', [0.31, 0.55, 1.0]),
        okHue: resolveThemeRgb(surface, '--stripe-ok', [0.133, 0.773, 0.369]),
      };
    }

    function initWebGL() {
      try {
        const opts = { alpha: false, antialias: false, depth: false, stencil: false, powerPreference: 'low-power', preserveDrawingBuffer: false };
        const ctx = canvas.getContext('webgl', opts) || canvas.getContext('experimental-webgl', opts);
        if (!ctx || typeof ctx.createShader !== 'function') return false;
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
        ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, atlas.width, atlas.height, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, atlas.data);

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
      let svgScale = 1;
      if (svg && typeof svg.getBoundingClientRect === 'function') {
        const vr = svg.getBoundingClientRect();
        originX = vr.left - sr.left;
        originY = vr.top - sr.top;
        if (vr.width > 0 && activeGraphData.vbW > 0) svgScale = vr.width / activeGraphData.vbW;
      } else {
        originX = 0;
        originY = 58;
      }
      nodeUniform.fill(0);
      const { nodes, pos } = activeGraphData;
      if (!nodes || !nodes.length || !pos) return;
      const prio = { running: 5, failed: 4, waiting_hold: 3, waiting: 2, sealed: 2, ok: 1 };
      const ranked = [];
      for (let i = 0; i < nodes.length; i++) {
        const n = nodes[i];
        const b = pos.get(n.id);
        if (!b) continue;
        const p = prio[n.bucket] || 0;
        if (p <= 0) continue;
        const cx = originX + (b.x + b.w * 0.5) * svgScale;
        const cy = originY + (b.y + b.h * 0.5) * svgScale;
        if (cx < -220 || cy < -220 || cx > (cssW || 1200) + 220 || cy > (cssH || 900) + 220) continue;
        ranked.push({ p, n, cx, cy, rad: Math.max(90, Math.min(185, Math.max(b.w, b.h) * 0.82 * svgScale)) });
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
      const nextDpr = Math.min(window.devicePixelRatio || 1, 2);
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
      return !destroyed && theme !== 'off' && hasRenderer && !document.hidden && canvas.isConnected && cssW > 8 && cssH > 8;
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
      gl.uniform1f(glState.uLight, 0.0);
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
          const cr = Math.min(255, Math.round((curPri[0] * (1 - mixS) + curSec[0] * mixS) * brGain * 255));
          const cg = Math.min(255, Math.round((curPri[1] * (1 - mixS) + curSec[1] * mixS) * brGain * 255));
          const cb = Math.min(255, Math.round((curPri[2] * (1 - mixS) + curSec[2] * mixS) * brGain * 255));
          const alpha = Math.max(0.03, Math.min(1, (0.18 + 0.46 * v) * curBright)).toFixed(2);
          ctx2d.strokeStyle = `rgba(${cr},${cg},${cb},${alpha})`;
          ctx2d.lineWidth = Math.max(1, (0.9 + v * 1.1) * zoom);
          ctx2d.beginPath();
          ctx2d.moveTo(x - dx, y - dy);
          ctx2d.lineTo(x + dx, y + dy);
          ctx2d.stroke();
        }
      }
    }

    function drawFrame() {
      if (destroyed || theme === 'off' || !hasRenderer || cssW < 8 || cssH < 8) return;
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
    }

    function stopLoop() {
      if (rafId && typeof window.cancelAnimationFrame === 'function') window.cancelAnimationFrame(rafId);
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
      if (!prefersReducedMotion() && isSurfaceVisible() && typeof window.requestAnimationFrame === 'function') {
        rafId = window.requestAnimationFrame(tick);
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
      if (typeof window.requestAnimationFrame !== 'function') return;
      lastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
      rafId = window.requestAnimationFrame(tick);
    }

    function applyThemeVisuals(instant = false) {
      surface.setAttribute('data-living-grid', theme);
      canvas.style.display = theme === 'off' || !hasRenderer ? 'none' : '';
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

    function setTheme(nextTheme, opts = {}) {
      const next = normalizeGraphBgTheme(nextTheme);
      const wasOff = theme === 'off';
      theme = next;
      applyThemeVisuals(Boolean(opts.instant || wasOff));
      if (theme === 'off') {
        stopLoop();
      } else {
        refreshTheme();
        resize();
        drawFrame();
        schedule();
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

    let ro = null;
    if (typeof window.ResizeObserver === 'function') {
      ro = new window.ResizeObserver(() => {
        resize();
        schedule();
      });
      ro.observe(surface);
    }
    const onVis = () => {
      if (document.hidden) stopLoop();
      else {
        refreshTheme();
        resize();
        schedule();
      }
    };
    document.addEventListener('visibilitychange', onVis);
    if (typeof window.addEventListener === 'function') window.addEventListener('resize', resize);

    refreshTheme();
    applyThemeVisuals(true);
    resize();
    schedule();

    return {
      syncGraph({ orientation: orient, nodes, pos, vbW }) {
        targetWindAng = orient === 'LR' ? 0.24 : 0.62;
        activeGraphData = { nodes: nodes || [], pos: pos || null, vbW: vbW || 960 };
        const hasRunning = Boolean(nodes && nodes.some((n) => n.bucket === 'running'));
        const allDone = Boolean(nodes && nodes.length > 0 && nodes.every((n) => n.bucket === 'ok' || n.bucket === 'superseded'));
        calmTarget = hasRunning ? 0.08 : (allDone ? 0.82 : 0.35);
        syncOriginAndNodes();
        if (theme !== 'off') {
          if (cssW < 8 || cssH < 8) resize();
          drawFrame();
          schedule();
        }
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
      setBrightness,
      getBrightness: () => Math.round(tgtBright * 100),
      destroy() {
        destroyed = true;
        stopLoop();
        ro?.disconnect();
        document.removeEventListener('visibilitychange', onVis);
        canvas.remove();
      },
    };
  }

  let livingGrid = null;
  function initLivingGrid() {
    const surface = document.getElementById('hero-graph-surface');
    const svg = document.getElementById('hero-dag-svg');
    livingGrid = createLivingAsciiGrid(surface, svg);
    if (surface && typeof surface.addEventListener === 'function') {
      surface.addEventListener('pointermove', (e) => livingGrid.onPointerMove(e.clientX, e.clientY));
      surface.addEventListener('pointerleave', () => livingGrid.onPointerLeave());
      surface.addEventListener('click', (e) => {
        if (!e.target?.closest?.('.g-node, .graph-float-bar')) {
          livingGrid.emitPulse(e.clientX, e.clientY, 0.72, false);
        }
      });
    }
  }

  // =========================================================================
  // 6. SECTION 01: LIVE DYNAMIC GRAPHS & ALL 6 DAG SURGERY SCENARIOS
  // =========================================================================
  const STRIPE = { ok: '#22c55e', running: '#4f8cff', waiting: '#f59e0b', sealed: '#a855f7', superseded: '#4b8a8e', waiting_hold: '#c96f0a' };
  const GLYPH_FOR = { ok: 'g-ok', running: 'g-running', waiting: 'g-waiting', sealed: 'g-lock', superseded: 'g-superseded', waiting_hold: 'g-hold' };

  const HERO_GRAPHS = {
    live: {
      metrics: '<span class="m-ok">3/7 done</span> · <span class="m-active">2 running</span> · <span class="m-warn">1 review</span><span class="v-sep"></span><span>48.2k tok</span><span class="v-sep"></span><span>3 hosts</span>',
      segs: ['ok', 'ok', 'ok', 'work', 'work', 'blocked', 'sealed'],
      nodes: [
        { id: 'goal',   layer: 0, slot: 1,   title: 'GoalPlan · Rev #1', sub: '3 ready @ t=0',        bucket: 'ok',      model: 'ne',         host: 'coord',     tok: '0 tok', meta: 'rev 1',   paths: 'root coordinator',     pips: [],                       detail: 'Pinned goal spec dispatching 3 parallel tracks with exclusive owned_paths.' },
        { id: 'auth',   layer: 1, slot: 0,   title: 'auth_tokens',       sub: 'Accepted · Gen 1',     bucket: 'ok',      model: 'h',          host: 'local',     tok: '14.2k', meta: '42s · g1', paths: 'internal/auth/**',     pips: ['approve', 'approve'],   detail: 'Approved by @ver-claude + @ver-google; write lease auto-downgraded to read.' },
        { id: 'shards', layer: 1, slot: 1,   title: 'shard_index',       sub: 'Running · 84%',        bucket: 'running', model: 'flash-next', host: 'local',     tok: '8.7k',  meta: '1m 04s',   paths: 'internal/store/**',    pips: [],                       detail: 'Active worker editing sharded index in shared checkout (zero worktrees).' },
        { id: 'mesh',   layer: 1, slot: 2,   title: 'mesh_bridge',       sub: 'In review · 1/2',      bucket: 'waiting', model: '3p',         host: 'linux-64c', tok: '11.4k', meta: '58s · g1', paths: 'internal/comlink/**',  pips: ['approve', 'pending'],   detail: 'Reported on remote Linux Build Box (fuse-overlayfs CoW); dual-family witnesses verifying.' },
        { id: 'tests',  layer: 2, slot: 0.4, title: 'integ_auth_db',     sub: 'Running · Unblocked',  bucket: 'running', model: 'ti',         host: 'local',     tok: '6.1k',  meta: '24s · g1', paths: 'tests/integration/**', pips: [],                       detail: 'Unblocked immediately when auth_tokens downgraded its path lease on report.' },
        { id: 'gate',   layer: 2, slot: 1.6, title: 'Accord Gate',       sub: 'Sealed Paillier 2/2',  bucket: 'sealed',  shape: 'hex', accord: 'sealed', model: 'ar', host: 'accord', tok: '0 tok', meta: '3072b', paths: 'read-only witnesses', pips: [], detail: 'Independent cross-family witnesses enforce workers ∩ witnesses = ∅.' },
        { id: 'ship',   layer: 3, slot: 1,   title: 'release_bundle',    sub: 'Auto-dispatch ready',  bucket: 'ok',      model: 'kr',         host: 'local',     tok: '7.8k',  meta: 'g1',       paths: 'dist/**',              pips: ['approve', 'approve'],   detail: 'Auto-dispatches <5ms after upstream witnesses settle — Verified by Nexum.' },
      ],
      edges: [
        { from: 'goal', to: 'auth', cls: '' }, { from: 'goal', to: 'shards', cls: 'is-feeding' }, { from: 'goal', to: 'mesh', cls: '' },
        { from: 'auth', to: 'tests', cls: 'is-feeding' }, { from: 'shards', to: 'tests', cls: 'is-feeding' },
        { from: 'shards', to: 'gate', cls: 'is-gate' }, { from: 'mesh', to: 'gate', cls: 'is-gate' },
        { from: 'tests', to: 'ship', cls: '' }, { from: 'gate', to: 'ship', cls: 'is-gate' },
      ],
    },
    split: {
      metrics: '<span class="m-ok">3/6 done</span> · <span class="m-active">2 split active</span> · <span class="m-warn">1 rewired</span><span class="v-sep"></span><span>PlanRevision #2</span><span class="v-sep"></span><span>&lt;4ms</span>',
      segs: ['ok', 'work', 'work', 'blocked', 'ok', 'ok'],
      nodes: [
        { id: 'goal',   layer: 0, slot: 1,    title: 'GoalPlan · Rev #2', sub: 'DAG Surgery · Split',  bucket: 'running',    model: 'ne',         host: 'coord',     tok: '<4ms',  meta: 'rev 2',    paths: 'PlanRevision #2',          pips: [],                     detail: 'Atomic nex_task_mutate(action="split") re-anchored without pausing running peers.' },
        { id: 'old',    layer: 1, slot: 0,    title: 'shard_index',       sub: 'Superseded by 2',      bucket: 'superseded', model: 'flash-next', host: 'local',     tok: '0 tok', meta: 'split',    paths: 'superseded_by:[2]',        pips: [],                     detail: 'Original coarse task replaced mid-flight; dimmed ghost-teal & omitted from EffectiveTotal.' },
        { id: 'sub1',   layer: 1, slot: 1,    title: 'shard_idx_read',    sub: 'New · readDB',         bucket: 'running',    model: 'h',          host: 'local',     tok: '5.2k',  meta: '19s · g1', paths: 'internal/store/read.go',   pips: [],                     detail: 'Replacement subtask #1 targeting zero-lock snapshot reads (Nexum readDB).' },
        { id: 'sub2',   layer: 1, slot: 2,    title: 'shard_idx_wal',     sub: 'New · 64c Mesh',       bucket: 'running',    model: 'xe',         host: 'linux-64c', tok: '4.9k',  meta: '21s · g1', paths: 'internal/store/wal.go',    pips: [],                     detail: 'Flagged heavy_compute=true → Mode A ScoreHost routed to 64c box.' },
        { id: 'tests',  layer: 2, slot: 0.65, title: 'integ_auth_db',     sub: 'Auto-rewired deps',    bucket: 'waiting',    model: '3p',         host: 'local',     tok: '7.3k',  meta: 'rewired',  paths: 'tests/integration/**',     pips: ['approve', 'pending'], detail: 'PendingDeps automatically rewired from shard_index → [shard_idx_read, shard_idx_wal].' },
        { id: 'broker', layer: 2, slot: 1.75, title: 'nex_verify_run',    sub: 'Single-flight ✓',      bucket: 'ok',         model: 'pro-next',   host: 'local',     tok: '0 tok', meta: 'Ed25519',  paths: 'ExecutionReceipt Ed25519', pips: ['approve', 'approve'], detail: 'BuildBroker coalesced race tests across workers + witnesses on tree_sha256.' },
        { id: 'ship',   layer: 3, slot: 1,    title: 'release_bundle',    sub: 'DFS acyclic ✓',        bucket: 'ok',         model: 'kr',         host: 'local',     tok: '6.4k',  meta: 'g1',       paths: 'dist/**',                  pips: ['approve'],            detail: 'Re-anchored PlanRevision verifies DFS acyclicity before dispatching downstream.' },
      ],
      edges: [
        { from: 'goal', to: 'old', cls: 'is-recovery' }, { from: 'goal', to: 'sub1', cls: 'is-feeding' }, { from: 'goal', to: 'sub2', cls: 'is-feeding' },
        { from: 'old', to: 'sub1', cls: 'is-recovery' }, { from: 'sub1', to: 'tests', cls: 'is-feeding' }, { from: 'sub2', to: 'tests', cls: 'is-feeding' },
        { from: 'sub2', to: 'broker', cls: '' }, { from: 'tests', to: 'ship', cls: '' }, { from: 'broker', to: 'ship', cls: '' },
      ],
    },
    gate: {
      metrics: '<span class="m-ok">3/6 done</span> · <span style="color:var(--sealed-fg);font-weight:600">Accord PASS</span> · <span class="m-active">2 actuated</span><span class="v-sep"></span><span>3072-bit Paillier</span>',
      segs: ['ok', 'ok', 'ok', 'sealed', 'work', 'work'],
      nodes: [
        { id: 'goal',   layer: 0, slot: 1,   title: 'GoalPlan · Gated', sub: 'Evidence-guarded',      bucket: 'ok',      model: 'ne',         host: 'coord',     tok: '0 tok', meta: 'plan',     paths: 'root coordinator',     pips: [],                     detail: 'Policy-gated rollout with cryptographic evidence preconditions.' },
        { id: 'bench',  layer: 1, slot: 0.3, title: 'perf_benchmarks',  sub: 'Accepted · p99 4.2ms',  bucket: 'ok',      model: 'flash-next', host: 'linux-64c', tok: '9.8k',  meta: '31s · g1', paths: 'bench/**',             pips: ['approve', 'approve'], detail: 'SHA-256 benchmark report attached as AccordGate evidence.' },
        { id: 'audit',  layer: 1, slot: 1.7, title: 'security_audit',   sub: 'Accepted · 0 findings', bucket: 'ok',      model: '3p',         host: 'local',     tok: '12.1k', meta: '54s · g1', paths: 'read-only audit',      pips: ['approve', 'approve'], detail: 'Red-team audit signed off with zero blocking advisories.' },
        { id: 'accord', layer: 2, slot: 1,   title: 'Accord Gate',      sub: 'EvaluateGuards PASS',   bucket: 'sealed',  shape: 'hex', accord: 'sealed', model: 'ar', host: 'accord', tok: '0 tok', meta: '3072b', paths: 'auto_actuate_binding', pips: [], detail: 'Sealed Accord passed; automatically spawns gated successor tasks.' },
        { id: 'canary', layer: 3, slot: 0.4, title: 'canary_deploy',    sub: 'Auto-actuated',         bucket: 'running', model: 'h',          host: 'local',     tok: '3.4k',  meta: '12s · g1', paths: 'deploy/canary/**',     pips: [],                     detail: 'Spawned automatically when AccordGate reached decided state.' },
        { id: 'docs',   layer: 3, slot: 1.6, title: 'release_notes',    sub: 'Auto-actuated',         bucket: 'running', model: 'flash-lite', host: 'local',     tok: '2.9k',  meta: '9s · g1',  paths: 'CHANGELOG.md',         pips: [],                     detail: 'Drafts release notes grounded in verified benchmark + audit receipts.' },
      ],
      edges: [
        { from: 'goal', to: 'bench', cls: '' }, { from: 'goal', to: 'audit', cls: '' },
        { from: 'bench', to: 'accord', cls: 'is-gate' }, { from: 'audit', to: 'accord', cls: 'is-gate' },
        { from: 'accord', to: 'canary', cls: 'is-feeding' }, { from: 'accord', to: 'docs', cls: 'is-feeding' },
      ],
    },
    tournament: {
      metrics: '<span class="m-ok">Winner 3.8×</span> · <span style="color:var(--superseded-fg)">1 pruned (-62% tok)</span> · <span class="m-active">1 fuzzing</span><span class="v-sep"></span><span>Surgical Worktrees</span>',
      segs: ['ok', 'ok', 'work', 'ok'],
      cluster: { ids: ['childA', 'childB'], label: 'NESTED CHILD SWARMS · SURGICAL WORKTREES · BOUNDED BUDGET' },
      nodes: [
        { id: 'goal',   layer: 0, slot: 1,   title: 'perf_architecture', sub: 'Sprouted 2 children',  bucket: 'running',    model: 'ne',         host: 'coord',     tok: '2 sub',  meta: 'race',     paths: 'internal/codec/**',    pips: [],                     detail: 'Competing child swarms racing on surgical scoped worktrees.' },
        { id: 'childA', layer: 1, slot: 0.3, title: 'child: zero_copy',  sub: 'Winner · 3.8× faster', bucket: 'ok',         model: 'h',          host: 'linux-64c', tok: '18.4k',  meta: 'won',      paths: 'codec/zerocopy/**',    pips: ['approve', 'approve'], stack: true, detail: 'Passed benchmark + witness review first; merged cleanly via merge_child.' },
        { id: 'childB', layer: 1, slot: 1.7, title: 'child: pool_v2',    sub: 'Pruned · saved 62%',   bucket: 'superseded', model: 'flash-next', host: 'local',     tok: 'pruned', meta: '-62%',     paths: 'tournament_eliminated', pips: [],                     stack: true, detail: 'Pruned early cleanly; partial artifacts archived, budget returned.' },
        { id: 'verify', layer: 2, slot: 0.3, title: 'fuzz_regression',   sub: 'Running on winner',    bucket: 'running',    model: 'xe',         host: 'linux-64c', tok: '6.4k',   meta: '26s · g1', paths: 'codec/*_test.go',      pips: [],                     detail: 'Fuzzing winning branch over Mode A remote build box.' },
        { id: 'ship',   layer: 3, slot: 1,   title: 'merge_codec_v3',    sub: 'Ready to land',        bucket: 'ok',         model: 'kr',         host: 'local',     tok: 'ready',  meta: 'g1',       paths: 'internal/codec/**',    pips: ['approve'],            detail: 'Lands winning architecture cleanly onto base checkout.' },
      ],
      edges: [
        { from: 'goal', to: 'childA', cls: '' }, { from: 'goal', to: 'childB', cls: 'is-recovery' },
        { from: 'childA', to: 'verify', cls: 'is-feeding' }, { from: 'verify', to: 'ship', cls: 'is-feeding' },
      ],
    },
    hold: {
      metrics: '<span class="m-warn">Swarm HOLD</span> · <span style="color:var(--superseded-fg)">1 remote cancel (&lt;20ms)</span> · <span class="m-active">1 continue</span>',
      segs: ['ok', 'blocked', 'work', 'ok'],
      nodes: [
        { id: 'goal', layer: 0, slot: 1, title: 'GoalPlan · Hold',  sub: 'swarm_wide=true',     bucket: 'waiting_hold', model: 'ne',         host: 'coord',     tok: '0 tok',  meta: 'paused', paths: 'auto_dispatch=HOLD',     pips: [],                     detail: 'nex_task_mutate(action="hold", swarm_wide=true) freezes new claims cleanly.' },
        { id: 'auth', layer: 1, slot: 0, title: 'auth_tokens',      sub: 'Accepted ✓',          bucket: 'ok',           model: 'h',          host: 'local',     tok: '14.2k',  meta: 'g1',     paths: 'internal/auth/**',       pips: ['approve', 'approve'], detail: 'Already settled — unaffected by swarm hold.' },
        { id: 'rem',  layer: 1, slot: 1, title: 'remote_fuzz_v1',   sub: 'Cancelled · remote',  bucket: 'superseded',   model: 'flash-next', host: 'linux-64c', tok: '0 tok',  meta: '<20ms',  paths: 'lease freed <20ms',      pips: [],                     detail: 'Mode A RemoteTaskCanceler stopped remote worker over Comlink & freed owned_paths.' },
        { id: 'held', layer: 1, slot: 2, title: 'db_migration',     sub: 'On hold · free path', bucket: 'waiting_hold', model: 'ti',         host: 'local',     tok: '0 tok',  meta: 'held',   paths: 'migrations/** (free)',   pips: [],                     detail: 'Held safely before claim; call resume to re-evaluate live deps & gates.' },
        { id: 'cont', layer: 2, slot: 1, title: 'integ_smoke',      sub: 'on_skip="continue"',  bucket: 'running',      model: 'c',          host: 'local',     tok: '5.5k',   meta: '18s · g1', paths: 'tests/smoke/**',       pips: [],                     detail: 'Rewired with on_skip="continue" so cancelled optional fuzz never stalls the DAG.' },
        { id: 'ship', layer: 3, slot: 1, title: 'release_bundle',   sub: 'Ready on resume',     bucket: 'ok',           model: 'kr',         host: 'local',     tok: 'queued', meta: 'g1',     paths: 'dist/**',                pips: [],                     detail: 'Cancelled & superseded tasks omitted cleanly from EffectiveTotal progress.' },
      ],
      edges: [
        { from: 'goal', to: 'auth', cls: '' }, { from: 'goal', to: 'rem', cls: 'is-recovery' }, { from: 'goal', to: 'held', cls: 'is-gate' },
        { from: 'auth', to: 'cont', cls: '' }, { from: 'rem', to: 'cont', cls: 'is-recovery' }, { from: 'held', to: 'ship', cls: 'is-gate' }, { from: 'cont', to: 'ship', cls: 'is-feeding' },
      ],
    },
    recover: {
      metrics: '<span class="m-ok">Gen-2 Recovered</span> · <span style="color:var(--superseded-fg)">2 dimmed ghost</span> · <span class="m-active">1 verifying</span><span class="v-sep"></span><span>Immutable Lineage</span>',
      segs: ['ok', 'ok', 'work', 'ok'],
      nodes: [
        { id: 'goal',  layer: 0, slot: 1,    title: 'GoalPlan · Recovery', sub: 'Immutable lineage',   bucket: 'ok',         model: 'ne',         host: 'coord', tok: '0 tok', meta: 'rev 2',    paths: 'root coordinator',  pips: [],                     detail: 'History is never erased — superseded branches dim into calm ghost-teal.' },
        { id: 'old1',  layer: 1, slot: 0.25, title: 'parser_v1',           sub: 'Superseded',          bucket: 'superseded', model: 'flash-next', host: 'local', tok: '0 tok', meta: 'closed',   paths: 'parser/v1 (closed)', pips: [],                    detail: 'Closed incomplete on edge case; superseded cleanly by parser_v2_fix.' },
        { id: 'fix1',  layer: 1, slot: 1.75, title: 'parser_v2_fix',       sub: 'Accepted · Gen 2',    bucket: 'ok',         model: 'h',          host: 'local', tok: '10.6k', meta: '36s · g2', paths: 'internal/parser/**', pips: ['approve', 'approve'], detail: 'Clean replacement track verified by dual-family witnesses.' },
        { id: 'old2',  layer: 2, slot: 0.25, title: 'old_downstream',      sub: 'Bypassed',            bucket: 'superseded', model: 'flash-lite', host: 'local', tok: '0 tok', meta: 'skipped',  paths: 'skipped cleanly',    pips: [],                    detail: 'Automatically marked bypassed rather than staining the dashboard red.' },
        { id: 'integ', layer: 2, slot: 1.75, title: 'integ_verify',        sub: 'Running · Active',    bucket: 'running',    model: '3p',         host: 'local', tok: '5.1k',  meta: '17s · g1', paths: 'tests/parser/**',    pips: [],                    detail: 'Consumes verified parser_v2_fix handoff cleanly.' },
        { id: 'ship',  layer: 3, slot: 1,    title: 'final_build',         sub: 'Unblocked ✓',         bucket: 'ok',         model: 'kr',         host: 'local', tok: 'ready', meta: 'g1',       paths: 'bin/**',             pips: ['approve'],           detail: 'Green path completes with full forensic lineage preserved.' },
      ],
      edges: [
        { from: 'goal', to: 'old1', cls: 'is-recovery' }, { from: 'goal', to: 'fix1', cls: '' },
        { from: 'old1', to: 'old2', cls: 'is-recovery' }, { from: 'old1', to: 'fix1', cls: 'is-recovery' },
        { from: 'fix1', to: 'integ', cls: 'is-feeding' }, { from: 'integ', to: 'ship', cls: 'is-feeding' },
      ],
    },
  };

  function segChildrenHtml(prog, kind) {
    if (prog === 'breakout' && kind === 'work') return '<span class="ps-ball"></span>';
    if (prog === 'pulse' && kind === 'work') return '<span class="ps-orb"></span>';
    if (prog === 'equalizer') return '<span class="ps-eq-p3"></span><span class="ps-eq-p2"></span><span class="ps-eq-p1"></span>';
    if (prog === 'charge' && kind === 'work') return '<span class="ps-chg-1"></span><span class="ps-chg-2"></span><span class="ps-chg-3"></span>';
    return '';
  }

  function renderHeroProgressBar() {
    const sc = HERO_GRAPHS[uiState.heroMode];
    const bar = document.getElementById('hero-step-bar');
    const metrics = document.getElementById('hero-board-metrics');
    if (metrics) metrics.innerHTML = sc.metrics;
    if (!bar) return;
    bar.setAttribute('data-progress-style', uiState.prog);
    bar.style.gridTemplateColumns = `repeat(${sc.segs.length}, minmax(0, 1fr))`;
    bar.innerHTML = sc.segs.map((kind) => {
      const cls = kind === 'ok' ? 'is-ok' : (kind === 'work' ? 'is-work' : (kind === 'sealed' ? 'is-sealed' : 'is-blocked'));
      return `<div class="board-step-seg ${cls}">${segChildrenHtml(uiState.prog, kind)}</div>`;
    }).join('');
  }

  function renderHeroGraph() {
    const graph = HERO_GRAPHS[uiState.heroMode];
    const svg = document.getElementById('hero-dag-svg');
    if (!svg) return;
    const isTD = uiState.heroOrient === 'TD';
    const W = isTD ? 940 : 1090;
    const H = isTD ? 488 : 400;
    const nw = isTD ? 236 : 216;
    const nh = 74;
    svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
    svg.style.minWidth = isTD ? '680px' : '820px';

    if (!graph.nodes.find((n) => n.id === uiState.selectedNodeId)) {
      uiState.selectedNodeId = graph.nodes.find((n) => n.bucket === 'running')?.id || graph.nodes[0].id;
    }

    const pos = new Map();
    const layerY = [18, 142, 266, 390];
    const layerX = [18, 294, 570, 846];
    graph.nodes.forEach((n) => {
      const x = isTD ? 44 + n.slot * 304 : layerX[n.layer];
      const y = isTD ? layerY[n.layer] : 26 + n.slot * 124;
      pos.set(n.id, { x, y, w: nw, h: nh });
    });

    svg.innerHTML = '';
    const defs = svgEl('defs');
    defs.innerHTML = '<marker id="hero-arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto" markerUnits="userSpaceOnUse"><path d="M0.5 1 L7.2 4 L0.5 7 Z" fill="#9aa0a6"/></marker>';
    svg.appendChild(defs);

    // Optional child-swarm cluster container
    if (graph.cluster) {
      const boxes = graph.cluster.ids.map((id) => pos.get(id)).filter(Boolean);
      const minX = Math.min(...boxes.map((b) => b.x)) - 18;
      const minY = Math.min(...boxes.map((b) => b.y)) - 28;
      const maxX = Math.max(...boxes.map((b) => b.x + b.w)) + 18;
      const maxY = Math.max(...boxes.map((b) => b.y + b.h)) + 16;
      svg.appendChild(svgEl('rect', {
        x: minX, y: minY, width: maxX - minX, height: maxY - minY, rx: 10,
        fill: 'rgba(79,140,255,0.06)', stroke: 'rgba(79,140,255,0.44)', 'stroke-width': 1.25, 'stroke-dasharray': '6 5',
      }));
      svg.appendChild(svgEl('text', {
        x: minX + 12, y: minY + 17, fill: '#7cb0ff', 'font-size': 11, 'font-family': 'ui-monospace,monospace', 'font-weight': 600,
      }, graph.cluster.label));
    }

    // Edges
    graph.edges.forEach((e) => {
      const a = pos.get(e.from), b = pos.get(e.to);
      if (!a || !b) return;
      let d;
      if (isTD) {
        const same = Math.abs(a.y - b.y) < 10;
        if (same) {
          const x1 = a.x + a.w, y1 = a.y + a.h / 2, x2 = b.x, y2 = b.y + b.h / 2, mx2 = (x1 + x2) / 2;
          d = `M ${x1} ${y1} C ${mx2} ${y1}, ${mx2} ${y2}, ${x2 - 4} ${y2}`;
        } else {
          const x1 = a.x + a.w / 2, y1 = a.y + a.h, x2 = b.x + b.w / 2, y2 = b.y, my2 = (y1 + y2) / 2;
          d = `M ${x1} ${y1} C ${x1} ${my2}, ${x2} ${my2}, ${x2} ${y2 - 4}`;
        }
      } else {
        const same = Math.abs(a.x - b.x) < 10;
        if (same) {
          const x1 = a.x + a.w / 2, y1 = a.y + a.h, x2 = b.x + b.w / 2, y2 = b.y, my2 = (y1 + y2) / 2;
          d = `M ${x1} ${y1} C ${x1} ${my2}, ${x2} ${my2}, ${x2} ${y2 - 4}`;
        } else {
          const x1 = a.x + a.w, y1 = a.y + a.h / 2, x2 = b.x, y2 = b.y + b.h / 2, mx2 = (x1 + x2) / 2;
          d = `M ${x1} ${y1} C ${mx2} ${y1}, ${mx2} ${y2}, ${x2 - 4} ${y2}`;
        }
      }
      const eg = svgEl('g', { class: `g-edge ${e.cls || ''}` });
      eg.appendChild(svgEl('path', { d, 'marker-end': 'url(#hero-arr)' }));
      svg.appendChild(eg);
    });

    // Dense Plugin Task Nodes
    graph.nodes.forEach((n, idx) => {
      const b = pos.get(n.id);
      const isSel = n.id === uiState.selectedNodeId;
      const g = svgEl('g', {
        class: `g-node is-dense${isSel ? ' is-selected' : ''}`,
        'data-node-id': n.id,
        'data-bucket': n.bucket,
        'data-accord': n.accord || null,
        transform: `translate(${b.x},${b.y})`,
      });

      if (n.shape === 'hex') {
        const c = 14;
        const pts = `${c},0 ${b.w - c},0 ${b.w},${b.h / 2} ${b.w - c},${b.h} ${c},${b.h} 0,${b.h / 2}`;
        g.appendChild(svgEl('polygon', { class: 'node-bg', points: pts }));
      } else {
        if (n.stack) {
          g.appendChild(svgEl('rect', { x: 4, y: 4, width: b.w - 8, height: b.h, rx: 7, fill: '#141821', stroke: '#2a303d', 'stroke-width': 1 }));
        }
        const clipId = `hero-clip-${uiState.heroMode}-${n.id}`;
        const cp = svgEl('clipPath', { id: clipId });
        cp.appendChild(svgEl('rect', { width: b.w, height: b.h, rx: 7 }));
        g.appendChild(cp);
        g.appendChild(svgEl('rect', { class: 'node-bg', width: b.w, height: b.h, rx: 7 }));
        g.appendChild(svgEl('rect', { x: 0, y: 0, width: 3.5, height: b.h, fill: STRIPE[n.bucket] || '#9aa0a6', 'clip-path': `url(#${clipId})` }));
      }

      const leftPad = n.shape === 'hex' ? 18 : 12;
      const gHost = svgEl('g', { transform: `translate(${leftPad},10)`, style: `color:${STRIPE[n.bucket] || '#9aa0a6'}` });
      populateGlyphHost(gHost, GLYPH_FOR[n.bucket] || 'g-ok');
      g.appendChild(gHost);

      g.appendChild(svgEl('text', { class: 'node-title', x: leftPad + 18, y: 20 }, n.title));
      g.appendChild(svgEl('text', { class: 'node-sub', x: leftPad + 18, y: 38 }, n.sub));

      // Verbatim Elemental Model Badge
      const item = BY_KEY[n.model] || BY_KEY.h;
      const mp = svgEl('g', { class: 'node-model-pill' });
      const dim = populateBadgeG(mp, item, uiState.pack, 22, idx + 11);
      const badgeRight = n.shape === 'hex' ? b.w - 18 : b.w - 10;
      mp.setAttribute('transform', `translate(${badgeRight - dim.w},${n.shape === 'hex' ? 14 : 9})`);
      g.appendChild(mp);

      if (n.pips && n.pips.length) {
        const pg = svgEl('g', { transform: `translate(${badgeRight - (n.pips.length - 1) * 11 - 4},38)` });
        n.pips.forEach((v, pi) => pg.appendChild(svgEl('circle', { class: 'node-wit-pip', cx: pi * 11, cy: 0, r: 3.5, 'data-verdict': v })));
        g.appendChild(pg);
      }

      if (n.shape !== 'hex') {
        g.appendChild(svgEl('line', { class: 'node-footer-line', x1: 10, y1: 49, x2: b.w - 10, y2: 49 }));
        g.appendChild(svgEl('text', { class: 'node-footer-tok', x: 12, y: 64 }, n.tok));
        if (n.host && n.host !== 'local') {
          const hw = Math.max(44, n.host.length * 6.8 + 12);
          const hp = svgEl('g', { transform: `translate(${12 + n.tok.length * 7.2 + 8},53)` });
          hp.appendChild(svgEl('rect', { class: 'node-host-bg', width: hw, height: 15, rx: 4 }));
          hp.appendChild(svgEl('text', { class: 'node-host-text', x: 6, y: 11.2 }, n.host));
          g.appendChild(hp);
        }
        g.appendChild(svgEl('text', { class: 'node-footer-meta', x: b.w - 10, y: 64, 'text-anchor': 'end' }, n.meta));
      }

      g.addEventListener('click', (ev) => {
        uiState.selectedNodeId = n.id;
        if (livingGrid && ev && typeof ev.clientX === 'number') {
          livingGrid.emitPulse(ev.clientX, ev.clientY, 0.92, false);
        }
        renderHeroGraph();
      });
      svg.appendChild(g);
    });

    if (livingGrid) {
      livingGrid.syncGraph({ orientation: uiState.heroOrient, nodes: graph.nodes, pos, vbW: W });
    }

    // Inspector Strip
    const sel = graph.nodes.find((n) => n.id === uiState.selectedNodeId) || graph.nodes[0];
    const selItem = BY_KEY[sel.model] || BY_KEY.h;
    const insp = document.getElementById('hero-dag-inspector');
    if (insp) {
      insp.style.setProperty('--stripe', STRIPE[sel.bucket] || '#4f8cff');
      const pillCls = sel.bucket === 'ok' ? 'pill-ok'
        : (sel.bucket === 'sealed' ? 'pill-sealed'
          : (sel.bucket === 'superseded' ? 'pill-superseded'
            : (sel.bucket === 'waiting_hold' ? 'pill-hold' : 'pill-info')));
      insp.innerHTML = `
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
          <strong style="font-size:13.5px">${sel.title}</strong>
          <span class="pill ${pillCls}">${glyphSvg(GLYPH_FOR[sel.bucket] || 'g-ok', 12)}${sel.sub}</span>
          <span class="mono muted" style="font-size:11.5px">Model: ${selItem.name} (${selItem.symbol})</span>
        </div>
        <div style="font-size:12.5px;color:var(--ink-muted);margin-top:4px">${sel.detail}</div>
        <div class="h-metrics mono tnum" style="margin-top:5px">
          <span>paths: <strong style="color:var(--ink-fg)">${sel.paths}</strong></span>
          <span>host: <strong style="color:var(--ink-fg)">${sel.host}</strong></span>
          <span>usage: <strong style="color:var(--ink-fg)">${sel.tok}</strong></span>
        </div>
      `;
    }

    document.querySelectorAll('[data-hero-mode]').forEach((b) => b.classList.toggle('active', b.dataset.heroMode === uiState.heroMode));
    const btnTD = document.getElementById('btn-orient-td');
    const btnLR = document.getElementById('btn-orient-lr');
    if (btnTD && btnLR) {
      btnTD.classList.toggle('active', isTD);
      btnTD.setAttribute('aria-pressed', String(isTD));
      btnLR.classList.toggle('active', !isTD);
      btnLR.setAttribute('aria-pressed', String(!isTD));
    }
  }

  // =========================================================================
  // 7. SECTION 03: HYBRID WORKSPACE ENGINE (with OverlayFS CoW)
  // =========================================================================
  function renderNc3() {
    const stage = document.getElementById('nc3-stage');
    const ctrls = document.getElementById('nc3-controls');
    if (!stage || !ctrls) return;
    document.getElementById('nc3-mode-shared')?.classList.toggle('active', uiState.nc3Mode === 'shared');
    document.getElementById('nc3-mode-wt')?.classList.toggle('active-err', uiState.nc3Mode === 'wt');
    ctrls.classList.toggle('hidden', uiState.nc3Mode === 'wt');

    if (uiState.nc3Mode === 'wt') {
      stage.innerHTML = `
        <div class="surface col-7 stack-sm mono" style="font-size:12px">
          <div style="color:var(--err-fg);font-weight:600">${glyphSvg('g-err', 12)} BLANKET WORKTREE-PER-AGENT (12 FULL CLONES BY DEFAULT)</div>
          <div class="grid-2" style="gap:10px">
            <div class="stripe-card stripe-err">../wt-agent-1/ <span class="muted">· 1.8 GB cold build cache</span></div>
            <div class="stripe-card stripe-err">../wt-agent-2/ <span class="muted">· blind to types changed in wt-1</span></div>
            <div class="stripe-card stripe-err">../wt-agent-3/ <span class="muted">· duplicate go test thrashes CPU</span></div>
            <div class="stripe-card stripe-err">../wt-swarm-B/ <span class="muted">· zero awareness of Swarm A edits</span></div>
          </div>
        </div>
        <div class="surface col-5 stack-sm" style="font-size:13px">
          <div class="mono" style="color:var(--err-fg);font-weight:600;font-size:12px">WHY BLANKET WORKTREES DON'T SCALE</div>
          <ul style="margin:0;padding-left:18px;color:var(--ink-muted);display:flex;flex-direction:column;gap:7px">
            <li>Every agent rebuilds cold Go / Rust / TS caches from scratch.</li>
            <li>Workers can’t see sibling interface changes until a serial merge wall.</li>
            <li>Use worktrees or CoW overlays surgically when files collide — not blindly for every agent.</li>
          </ul>
        </div>
      `;
      return;
    }

    const rowsByStep = {
      1: [
        { path: 'internal/auth/**', owner: 'Swarm A · @coder-1 (workspace: "inherit")', badge: 'WRITE LEASE', glyph: 'g-running', stripe: 'stripe-active', pill: 'pill-info' },
        { path: 'internal/store/**', owner: 'Swarm A · @coder-2 (enforced local task lease)', badge: 'WRITE LEASE', glyph: 'g-running', stripe: 'stripe-active', pill: 'pill-info' },
        { path: 'cmd/server/**', owner: 'Swarm B · @api-1 (Peer Workspace Bus)', badge: 'SIBLING SWARM', glyph: 'g-ok', stripe: 'stripe-ok', pill: 'pill-ok' },
        { path: 'web/components/**', owner: 'Solo Chat · you (soft claim)', badge: 'SOLO SESSION', glyph: 'g-lock', stripe: 'stripe-sealed', pill: 'pill-sealed' },
      ],
      2: [
        { path: 'internal/auth/**', owner: 'Swarm A · @coder-1 reported → @integ-1 UNLOCKED', badge: 'READ DOWNGRADE', glyph: 'g-superseded', stripe: 'stripe-sup', pill: 'pill-superseded' },
        { path: 'internal/store/**', owner: 'Swarm A · @coder-2 still editing', badge: 'WRITE LEASE', glyph: 'g-running', stripe: 'stripe-active', pill: 'pill-info' },
        { path: 'cmd/server/**', owner: 'Swarm B · @api-1 reads fresh auth types live', badge: 'LIVE VISIBILITY', glyph: 'g-ok', stripe: 'stripe-ok', pill: 'pill-ok' },
        { path: 'web/components/**', owner: 'Solo Chat · PostToolUse keeps paths disjoint', badge: 'ZERO CONFLICTS', glyph: 'g-ok', stripe: 'stripe-ok', pill: 'pill-ok' },
      ],
      3: [
        { path: 'go test -race ./... (6 concurrent callers)', owner: 'Swarm A + Swarm B + @ver-claude + @ver-google + Solo', badge: '1 COALESCED BUILD', glyph: 'g-ok', stripe: 'stripe-ok', pill: 'pill-ok' },
        { path: 'CPU Semaphore · GOMAXPROCS=4 -p 2', owner: 'Host BuildBroker prevents laptop thermal meltdown', badge: 'GOCACHE SHARED', glyph: 'g-running', stripe: 'stripe-active', pill: 'pill-info' },
        { path: 'tree_sha256: 9a4e…c102 (LRU + SQLite WAL)', owner: 'Read-only witnesses verify receipt in 1.2ms', badge: 'ED25519 RECEIPT', glyph: 'g-ok', stripe: 'stripe-warn', pill: 'pill-warn' },
        { path: 'Fail-Closed Command Guard', owner: 'Rejects -exec/-toolexec, path traversal & unsafe env', badge: 'FAIL-CLOSED', glyph: 'g-lock', stripe: 'stripe-sealed', pill: 'pill-sealed' },
      ],
      4: [
        { path: 'internal/codec/frame.go (COLLISION DETECTED)', owner: 'Swarm A + Tournament Child B both need same file', badge: 'FALLBACK TRIGGERED', glyph: 'g-warn', stripe: 'stripe-warn', pill: 'pill-warn' },
        { path: 'workspace: "worktree" · scoped_paths: ["internal/codec/**"]', owner: 'include_dirty_paths snapshots ONLY matching dirty files', badge: 'SURGICAL WORKTREE', glyph: 'g-lock', stripe: 'stripe-sealed', pill: 'pill-sealed' },
        { path: 'Remote Linux fuse-overlayfs CoW', owner: 'Zero-copy instant isolated upperdir for remote mesh workers', badge: 'OVERLAYFS COW', glyph: 'g-running', stripe: 'stripe-active', pill: 'pill-info' },
        { path: 'merge_child(allow_disjoint_dirty=true)', owner: 'Lands winner cleanly; ErrUnmergedChanges blocks accidental kill', badge: 'SAFE LANDING', glyph: 'g-ok', stripe: 'stripe-ok', pill: 'pill-ok' },
      ],
    };

    const notesByStep = {
      1: '90% of swarm work touches disjoint files. Nectere keeps Swarm A, Swarm B, and your solo Antigravity chat in ONE working tree with enforced local Nexum task leases — zero duplicate build caches, instant visibility.',
      2: 'downgrade_to_read_on_report immediately drops @coder-1’s write lock to read-only on report, waking queued integrators while witnesses review. Zero branch merges needed.',
      3: 'Phase 0B BuildBroker (nex_verify_run) is callable by BOTH workers and read-only verifiers: identical builds single-flight coalesce into 1 run and return an Ed25519-signed ExecutionReceipt.',
      4: 'When two agents genuinely must edit the exact same file (or race competing implementations), Nectere spawns a surgical scoped worktree locally — or an instant zero-copy fuse-overlayfs CoW workspace on remote Linux — and lands winners cleanly via merge_child.',
    };

    const rightTitle = uiState.nc3Step === 4 ? 'SURGICAL WORKTREE + OVERLAYFS COW'
      : (uiState.nc3Step === 3 ? 'PHASE 0B SINGLE-FLIGHT BUILD BROKER' : 'SHARED TREE + PEER WORKSPACE BUS');
    stage.innerHTML = `
      <div class="surface col-7 stack-sm">
        <div class="surface-head" style="margin-bottom:0">
          <span class="muted">${uiState.nc3Step === 4 ? 'HYBRID · MAIN TREE + SCOPED WORKTREE / OVERLAYFS' : 'ONE WORKING TREE · /repos/app (0 extra worktrees)'}</span>
          <span style="color:var(--ok-fg);font-weight:600">${uiState.nc3Step === 4 ? 'SCOPED ISOLATION' : 'WARM CACHE'}</span>
        </div>
        ${rowsByStep[uiState.nc3Step].map((r) => `
          <div class="stripe-card ${r.stripe} row-between mono" style="font-size:12px">
            <div>
              <div style="color:var(--ink-fg);font-weight:600">${r.path}</div>
              <div class="muted" style="margin-top:2px">${r.owner}</div>
            </div>
            <span class="pill ${r.pill}">${glyphSvg(r.glyph, 12)}${r.badge}</span>
          </div>
        `).join('')}
      </div>
      <div class="surface col-5 stack-md" style="justify-content:space-between">
        <div class="stack-sm">
          <div class="mono" style="color:var(--info-fg);font-size:12px;font-weight:600">${rightTitle}</div>
          <p style="margin:0;font-size:13.5px;color:var(--ink-secondary);line-height:1.62">${notesByStep[uiState.nc3Step]}</p>
        </div>
        <div class="tray mono muted" style="font-size:12px">
          <div style="color:var(--ink-fg);font-weight:600;margin-bottom:4px">Best of both worlds:</div>
          Shared tree by default · surgical <span style="color:var(--sealed-fg)">worktree</span> &amp; <span style="color:var(--info-fg)">fuse-overlayfs</span> CoW on collision · <span style="color:var(--ok-fg)">ErrUnmergedChanges</span> kill guard.
        </div>
      </div>
    `;

    document.querySelectorAll('[data-nc3-step]').forEach((b) => {
      b.classList.toggle('active-ok', parseInt(b.dataset.nc3Step, 10) === uiState.nc3Step);
    });
  }

  // =========================================================================
  // 8. SECTION 04: MODE A MESH-FIRST ROUTING & SCOREHOST
  // =========================================================================
  function renderNc4() {
    const isDormant = !uiState.nc4Live || uiState.nc4Policy === 'local_only';
    const lbl = document.getElementById('nc4-toggle-lbl');
    if (lbl) {
      lbl.textContent = isDormant ? 'DORMANT (0 EGRESS)' : `MODE A · ${uiState.nc4Policy.toUpperCase()}`;
      lbl.style.color = isDormant ? 'var(--ink-muted)' : 'var(--ok-fg)';
    }

    // Sync topbar freshness pill live with Mesh toggle!
    const topDot = document.getElementById('top-fresh-dot');
    const topHosts = document.getElementById('top-mesh-hosts');
    if (topDot && topHosts) {
      topDot.className = isDormant ? 'status-dot warn' : 'status-dot ok';
      topHosts.textContent = isDormant ? 'local only' : '3 hosts';
    }

    const heavyTarget = isDormant ? 0 : 1;
    const hosts = [
      {
        name: 'MacBook Pro · Local (8c)',
        role: isDormant ? 'All local tasks (0 network egress)' : (uiState.nc4Policy === 'auto_resource' ? 'Coordinator + light UX / doc tasks' : (uiState.nc4Policy === 'mesh_only' ? 'Coordinator only (fail-closed remote)' : 'Coordinator + fallback only')),
        score: isDormant ? 'LOCAL' : (uiState.nc4HeavySim ? 'ScoreHost: 41' : 'ScoreHost: 68'),
        cpuIdle: uiState.nc4HeavySim && heavyTarget === 0 ? '12% idle (HOT)' : (isDormant ? '58% idle' : '89% idle · cool'),
        mem: '25 GiB avail',
        ping: '0ms local',
        sync: 'fp: e60a5c23 · GoCache warm',
        activeTask: uiState.nc4HeavySim && heavyTarget === 0 ? '⚡ go test -race ./... (throttling laptop)' : (isDormant ? '6 / 8 slots local' : '2 / 8 slots (UX + coord)'),
      },
      {
        name: 'Linux Build Box · 64c',
        role: 'Heavy Compute: Race Tests, Fuzz, Benchmarks',
        score: isDormant ? 'OFFLINE' : 'ScoreHost: 97 ★',
        cpuIdle: isDormant ? 'dormant' : (uiState.nc4HeavySim && heavyTarget === 1 ? '74% idle · running race' : '95% idle'),
        mem: '96 GiB avail',
        ping: isDormant ? 'dormant' : '11ms E2EE',
        sync: isDormant ? 'sandbox: {}' : 'fuse-overlayfs CoW · warm',
        activeTask: isDormant ? 'offline (opt-in)' : (uiState.nc4HeavySim && heavyTarget === 1 ? '⚡ AUTO-ROUTED: heavy_compute race test ✓' : '14 / 64 slots · ready'),
      },
      {
        name: 'Remote Host · GPU (16c)',
        role: 'Verifier Farm + Parallel Integration Pool',
        score: isDormant ? 'OFFLINE' : 'ScoreHost: 84',
        cpuIdle: isDormant ? 'dormant' : '88% idle',
        mem: '48 GiB avail',
        ping: isDormant ? 'dormant' : '19ms E2EE',
        sync: isDormant ? 'sandbox: {}' : 'OpWorkspaceLeaseDelta ✓',
        activeTask: isDormant ? 'offline (opt-in)' : (uiState.nc4Policy === 'prefer_mesh' || uiState.nc4Policy === 'mesh_only' ? '8 / 16 slots · witnesses + integ' : '4 / 16 slots · standby'),
      },
    ];

    const rack = document.getElementById('nc4-rack');
    if (rack) {
      rack.innerHTML = hosts.map((h, i) => {
        const lit = i === 0 || !isDormant;
        const isWinner = !isDormant && uiState.nc4HeavySim && i === heavyTarget;
        const stripeCls = isWinner ? 'stripe-ok' : (lit ? (i === 0 ? 'stripe-active' : 'stripe-ok') : '');
        return `
          <div class="stripe-card ${stripeCls} stack-sm" style="background:var(--surface-card);padding:14px 14px 14px 17px;opacity:${lit ? '1' : '0.58'};${isWinner ? 'border-color:var(--ok-border);box-shadow:0 0 22px rgba(34,197,94,0.18);' : ''}">
            <div class="space-between mono" style="font-size:12px">
              <span style="display:inline-flex;align-items:center;gap:7px;font-weight:600;color:var(--ink-fg)">
                <span class="status-dot ${lit ? 'ok' : ''}"></span>${h.name}
              </span>
              <span class="pill ${lit ? 'pill-ok' : ''}">${h.score}</span>
            </div>
            <div style="font-size:12.5px;color:var(--ink-muted)">${h.role}</div>
            <div class="h-metrics mono tnum">
              <span>${h.cpuIdle}</span>
              <span>${h.mem}</span>
              <span>${h.ping}</span>
            </div>
            <div class="tray space-between mono" style="padding:7px 9px;font-size:11.5px">
              <span style="color:${isWinner ? 'var(--ok-fg)' : 'var(--ink-fg)'};font-weight:${isWinner ? '600' : '400'}">${h.activeTask}</span>
              <span style="color:${lit ? 'var(--info-fg)' : 'var(--ink-muted)'}">${h.sync}</span>
            </div>
          </div>
        `;
      }).join('');
    }

    const bar = document.getElementById('nc4-bar');
    if (bar) {
      bar.innerHTML = isDormant
        ? `<span class="muted">${glyphSvg('g-pending', 12)} Default sidecar ships with sandbox: {} and zero outbound network egress. Flip toggle or pick auto_resource to preview Mode A ScoreHost routing.</span>
           <span class="pill pill-info">100% Opt-In</span>`
        : `<span style="color:var(--ok-fg)">${glyphSvg('g-ok', 12)} MODE A (${uiState.nc4Policy}) · 30-worker cross-node stress verified · 16 OS telemetry signals · fuse-overlayfs CoW</span>
           <span class="pill pill-sealed">${glyphSvg('g-lock', 12)} ActionCard (&lt;3.5 KB Ed25519): Approve Prod Cut</span>`;
    }

    document.querySelectorAll('[data-nc4-policy]').forEach((b) => b.classList.toggle('active', b.dataset.nc4Policy === uiState.nc4Policy));
    const heavyBtn = document.getElementById('nc4-heavy-btn');
    if (heavyBtn) {
      heavyBtn.classList.toggle('active-ok', uiState.nc4HeavySim);
      heavyBtn.textContent = uiState.nc4HeavySim ? '✓ Heavy Race Test Offloaded (Reset)' : '⚡ Simulate heavy_compute Race Test';
    }
  }

  // =========================================================================
  // 9. SECTION 05: TWO-PLANE CONVERGENCE COCKPIT (with Live Elemental Badges)
  // =========================================================================
  const nc1Scenarios = {
    clean: {
      btnCls: 'active-ok',
      status: 'SETTLED <5ms',
      pillCls: 'pill-ok',
      glyph: 'g-ok',
      disc: [
        { model: 'h', who: '@coder-1', stripe: 'stripe-active', text: '[#task:auth] Patched token refresh race; unit tests green via nex_verify_run.' },
        { model: '3p', who: '@ver-claude', stripe: 'stripe-ok', text: 'Verified edge cases + Ed25519 ExecutionReceipt — clean.' },
        { model: 'flash-next', who: '@ver-google', stripe: 'stripe-ok', text: 'Verified diff & race test output — approved.' },
      ],
      comm: [
        { stripe: 'stripe-ok', glyph: 'g-ok', text: 'WorkReport sha256:9f4c…e81 · Gen 1' },
        { stripe: 'stripe-ok', glyph: 'g-ok', text: '2/2 Cross-Family Witnesses APPROVED (Opus 5.5 + Flash Next)' },
        { stripe: 'stripe-ok', glyph: 'g-ok', text: 'auto_settle → TaskAccepted · downstream unblocked' },
      ],
    },
    dissent: {
      btnCls: 'active-err',
      status: 'BLOCK_FAST → GEN 2',
      pillCls: 'pill-err',
      glyph: 'g-err',
      disc: [
        { model: 'h', who: '@coder-2', stripe: 'stripe-active', text: '[#task:cache] Submitted LRU eviction rewrite.' },
        { model: '3p', who: '@ver-claude', stripe: 'stripe-err', text: 'BLOCKING: mutex released before pointer swap on line 84.' },
        { model: 'ne', who: '@coordinator', stripe: 'stripe-warn', text: 'Cancelled idle sibling witness; injected calibration into Gen 2.' },
      ],
      comm: [
        { stripe: 'stripe-err', glyph: 'g-err', text: 'block_fast tripped on 1st dissent — zero wasted 2nd review tokens' },
        { stripe: 'stripe-active', glyph: 'g-running', text: 'Auto-rework Gen 2 dispatched with exact line-84 fix brief' },
        { stripe: 'stripe-ok', glyph: 'g-ok', text: 'Gen-2 approved by both families → settled cleanly' },
      ],
    },
    spec: {
      btnCls: 'active',
      status: 'SPEC RENEGOTIATED',
      pillCls: 'pill-info',
      glyph: 'g-superseded',
      disc: [
        { model: 'ti', who: '@coder-3', stripe: 'stripe-warn', text: '[#hazards] Acceptance criteria contradict live API schema.' },
        { model: 'ne', who: '@coordinator', stripe: 'stripe-sealed', text: 'Updated PlanRevision #2 via nex_task_mutate with corrected contract.' },
      ],
      comm: [
        { stripe: 'stripe-active', glyph: 'g-warn', text: 'outcome: specification_defect_reported (no blind retry loop)' },
        { stripe: 'stripe-sup', glyph: 'g-superseded', text: 'Prior task marked superseded; replacement task leased cleanly' },
      ],
    },
  };

  function renderNc1() {
    const s = nc1Scenarios[uiState.nc1Scenario] || nc1Scenarios.clean;
    const discEl = document.getElementById('nc1-discussion');
    if (discEl) {
      discEl.innerHTML = '';
      s.disc.forEach((entry, idx) => {
        const card = document.createElement('div');
        card.className = `stripe-card ${entry.stripe} plane-entry`;
        const bSlot = document.createElement('div');
        bSlot.className = 'plane-badge-slot';
        bSlot.appendChild(createHtmlBadge(entry.model, uiState.pack, 24, idx + 31));
        const body = document.createElement('div');
        body.className = 'plane-body mono';
        body.innerHTML = `<strong style="color:var(--info-fg)">${entry.who}</strong> <span style="color:var(--ink-secondary)">${entry.text}</span>`;
        card.appendChild(bSlot);
        card.appendChild(body);
        discEl.appendChild(card);
      });
    }
    const commEl = document.getElementById('nc1-commitment');
    if (commEl) {
      commEl.innerHTML = s.comm.map((c) => `
        <div class="stripe-card ${c.stripe}" style="display:flex;align-items:center;gap:8px">
          ${glyphSvg(c.glyph, 13)}
          <span>${c.text}</span>
        </div>
      `).join('');
    }
    const st = document.getElementById('nc1-status');
    if (st) {
      st.className = `pill ${s.pillCls}`;
      st.innerHTML = `${glyphSvg(s.glyph, 12)}${s.status}`;
    }
    document.querySelectorAll('[data-nc1]').forEach((b) => {
      b.classList.remove('active', 'active-ok', 'active-err');
      if (b.dataset.nc1 === uiState.nc1Scenario) b.classList.add(s.btnCls);
    });
  }

  // =========================================================================
  // 10. SECTION 06: LIVE ANTIGRAVITY INLINE CHAT CARD (LOOPING SVG LIFECYCLE)
  // =========================================================================
  const NC5_STAGES = [
    {
      pill: 'Stage 1/4 · Dispatching',
      pillCls: 'pill-info',
      toolChip: 'nex_swarm_init · 4 tasks · shared tree',
      dotCls: 'info',
      cardBadge: 'DISPATCHING · 1/4',
      cardBadgeCls: 'pill-info',
      metrics: '<span>Graph TD</span><span>shared tree</span><span>0 worktrees</span><span>2 paths locked</span>',
      segs: ['ok', 'work', 'work', 'pending'],
      footerLeft: 'owned_paths locked: internal/auth/** · tests/rate_limit/**',
      footerRight: '0 worktrees needed',
      reply: 'Initialized swarm <strong>auth-hardening</strong> — fanning out <code>auth_middleware</code> and <code>rate_limit_tests</code> in parallel inside your shared working tree.',
      nodes: [
        { id: 'plan', x: 205, y: 12,  w: 230, h: 52, title: 'GoalPlan · auth-hardening', sub: '2 parallel tracks ready', bucket: 'ok',      model: 'ne',         pips: [] },
        { id: 'auth', x: 34,  y: 96,  w: 248, h: 56, title: 'auth_middleware',           sub: 'Claimed · internal/auth/**', bucket: 'running', model: 'h',          pips: [] },
        { id: 'rate', x: 358, y: 96,  w: 248, h: 56, title: 'rate_limit_tests',          sub: 'Claimed · tests/rate_limit/**', bucket: 'running', model: 'flash-next', pips: [] },
        { id: 'sec',  x: 186, y: 182, w: 268, h: 52, title: 'security_review · witness', sub: 'Queued · cross-family gate', bucket: 'pending', model: '3p',         pips: ['pending', 'pending'] },
      ],
      edges: [
        { from: 'plan', to: 'auth', active: true },
        { from: 'plan', to: 'rate', active: true },
        { from: 'auth', to: 'sec',  active: false },
        { from: 'rate', to: 'sec',  active: false },
      ],
    },
    {
      pill: 'Stage 2/4 · Parallel Build',
      pillCls: 'pill-info',
      toolChip: 'nex_verify_run · single-flight go test',
      dotCls: 'info',
      cardBadge: 'RUNNING · 2 ACTIVE',
      cardBadgeCls: 'pill-info',
      metrics: '<span>Graph TD</span><span>2 workers live</span><span>BuildBroker ✓</span><span>16.4k tok</span>',
      segs: ['ok', 'work', 'work', 'pending'],
      footerLeft: 'Single-flight BuildBroker: go test ./internal/auth/... PASS (1.4s)',
      footerRight: 'workers ∩ witnesses = ∅',
      reply: 'Both workers are editing disjoint paths live in the same checkout while <code>nex_verify_run</code> shares one compiled test build.',
      nodes: [
        { id: 'plan', x: 205, y: 12,  w: 230, h: 52, title: 'GoalPlan · auth-hardening', sub: 'Coordinator parked (0 tok)', bucket: 'ok',      model: 'ne',         pips: [] },
        { id: 'auth', x: 34,  y: 96,  w: 248, h: 56, title: 'auth_middleware',           sub: 'Editing · 78% · 11.2k tok', bucket: 'running', model: 'h',          pips: [] },
        { id: 'rate', x: 358, y: 96,  w: 248, h: 56, title: 'rate_limit_tests',          sub: 'Running tests · 5.2k tok',  bucket: 'running', model: 'flash-next', pips: [] },
        { id: 'sec',  x: 186, y: 182, w: 268, h: 52, title: 'security_review · witness', sub: 'Waiting on SHA-256 reports', bucket: 'waiting', model: '3p',         pips: ['pending', 'pending'] },
      ],
      edges: [
        { from: 'plan', to: 'auth', active: true },
        { from: 'plan', to: 'rate', active: true },
        { from: 'auth', to: 'sec',  active: false },
        { from: 'rate', to: 'sec',  active: false },
      ],
    },
    {
      pill: 'Stage 3/4 · Witness Review',
      pillCls: 'pill-warn',
      toolChip: 'nex_witness_review · cross-family (Claude Opus)',
      dotCls: 'warn',
      cardBadge: 'VERIFYING · 3/4',
      cardBadgeCls: 'pill-warn',
      metrics: '<span>Graph TD</span><span>2 SHA-256 reports</span><span>cross_family</span><span>24.8k tok</span>',
      segs: ['ok', 'ok', 'ok', 'work'],
      footerLeft: 'Witness @ver-opus inspecting sha256:9e4a… + sha256:41bc…',
      footerRight: 'Ed25519 signing…',
      reply: 'Workers submitted content-addressed SHA-256 reports. An independent Claude Opus witness is auditing the diff before settlement.',
      nodes: [
        { id: 'plan', x: 205, y: 12,  w: 230, h: 52, title: 'GoalPlan · auth-hardening', sub: '2/2 worker reports sealed', bucket: 'ok',      model: 'ne',         pips: [] },
        { id: 'auth', x: 34,  y: 96,  w: 248, h: 56, title: 'auth_middleware',           sub: 'Reported · sha256:9e4a…',   bucket: 'ok',      model: 'h',          pips: ['approve'] },
        { id: 'rate', x: 358, y: 96,  w: 248, h: 56, title: 'rate_limit_tests',          sub: 'Reported · 14/14 PASS',     bucket: 'ok',      model: 'flash-next', pips: ['approve'] },
        { id: 'sec',  x: 186, y: 182, w: 268, h: 52, title: 'security_review · witness', sub: 'Auditing diff · 0 findings', bucket: 'running', model: '3p',         pips: ['approve', 'pending'] },
      ],
      edges: [
        { from: 'plan', to: 'auth', active: false },
        { from: 'plan', to: 'rate', active: false },
        { from: 'auth', to: 'sec',  active: true },
        { from: 'rate', to: 'sec',  active: true },
      ],
    },
    {
      pill: 'Stage 4/4 · Settled',
      pillCls: 'pill-ok',
      toolChip: 'nex_proof_export · Ed25519 verified',
      dotCls: 'ok',
      cardBadge: '4/4 SETTLED ✓',
      cardBadgeCls: 'pill-ok',
      metrics: '<span>Graph TD</span><span>0 conflicts</span><span>0 findings</span><span>28.1k tok · 48s</span>',
      segs: ['ok', 'ok', 'ok', 'ok'],
      footerLeft: 'Proof sealed: sha256:9e4a…c21f · offline verifiable (Nexum)',
      footerRight: 'Ready to commit ✓',
      reply: 'All 4 tasks settled with <strong>0 security findings</strong> and <strong>0 merge conflicts</strong>. Your working tree is tested, verified, and ready to commit.',
      nodes: [
        { id: 'plan', x: 205, y: 12,  w: 230, h: 52, title: 'GoalPlan · auth-hardening', sub: 'Settled · 48s total',        bucket: 'ok', model: 'ne',         pips: [] },
        { id: 'auth', x: 34,  y: 96,  w: 248, h: 56, title: 'auth_middleware',           sub: 'Accepted · Gen 1',           bucket: 'ok', model: 'h',          pips: ['approve', 'approve'] },
        { id: 'rate', x: 358, y: 96,  w: 248, h: 56, title: 'rate_limit_tests',          sub: 'Accepted · 14/14 PASS',      bucket: 'ok', model: 'flash-next', pips: ['approve', 'approve'] },
        { id: 'sec',  x: 186, y: 182, w: 268, h: 52, title: 'security_review · witness', sub: 'Signed approve · 0 findings', bucket: 'ok', model: '3p',         pips: ['approve', 'approve'] },
      ],
      edges: [
        { from: 'plan', to: 'auth', active: false },
        { from: 'plan', to: 'rate', active: false },
        { from: 'auth', to: 'sec',  active: false },
        { from: 'rate', to: 'sec',  active: false },
      ],
    },
  ];

  let nc5Stage = 0;
  let nc5Playing = !prefersReducedMotion();
  let nc5Timer = 0;

  function restartNc5LoopRail() {
    const fill = document.getElementById('nc5-loop-fill');
    if (!fill) return;
    fill.classList.remove('is-animating');
    // Force reflow cleanly when running in browser
    void fill.offsetWidth;
    if (nc5Playing && !prefersReducedMotion()) {
      fill.classList.add('is-animating');
    } else {
      fill.style.width = `${((nc5Stage + 1) / NC5_STAGES.length) * 100}%`;
    }
  }

  function renderNc5InlineCard() {
    const st = NC5_STAGES[nc5Stage] || NC5_STAGES[0];
    const stagePill = document.getElementById('nc5-stage-pill');
    if (stagePill) { stagePill.className = `pill ${st.pillCls} tnum`; stagePill.textContent = st.pill; }
    const chip = document.getElementById('nc5-tool-chip');
    if (chip) chip.textContent = st.toolChip;
    const dot = document.getElementById('nc5-card-dot');
    if (dot) dot.className = `status-dot ${st.dotCls}`;
    const badge = document.getElementById('nc5-card-badge');
    if (badge) { badge.className = `pill ${st.cardBadgeCls} tnum`; badge.textContent = st.cardBadge; }
    const metrics = document.getElementById('nc5-card-metrics');
    if (metrics) metrics.innerHTML = st.metrics;
    const reply = document.getElementById('nc5-agent-reply');
    if (reply) reply.innerHTML = st.reply;
    const footer = document.getElementById('nc5-card-footer');
    if (footer) footer.innerHTML = `<span>${st.footerLeft}</span><span style="color:var(--ok-fg)">${st.footerRight}</span>`;

    // Sync inline progress bar with page progress skin
    const bar = document.getElementById('nc5-step-bar');
    if (bar) {
      bar.setAttribute('data-progress-style', uiState.prog);
      bar.style.gridTemplateColumns = `repeat(${st.segs.length}, minmax(0, 1fr))`;
      bar.innerHTML = st.segs.map((k) => {
        const cls = k === 'ok' ? 'is-ok' : k === 'work' ? 'is-work' : '';
        return `<span class="board-step-seg ${cls}">${segChildrenHtml(uiState.prog, k)}</span>`;
      }).join('');
    }

    // Update step buttons & play button
    document.querySelectorAll('[data-nc5-stage]').forEach((b) => {
      b.classList.toggle('active', Number(b.dataset.nc5Stage) === nc5Stage);
    });
    const playBtn = document.getElementById('nc5-play-btn');
    if (playBtn) {
      playBtn.textContent = nc5Playing ? '⏸ Playing' : '▶ Paused';
      playBtn.setAttribute('aria-pressed', String(nc5Playing));
      playBtn.classList.toggle('active', nc5Playing);
    }

    // Render looping SVG mini-DAG inside the inline chat card
    const svg = document.getElementById('nc5-inline-svg');
    if (!svg) return;
    svg.innerHTML = '';

    const defs = svgEl('defs');
    defs.innerHTML = '<marker id="nc5-arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto" markerUnits="userSpaceOnUse"><path d="M0.5 1 L7.2 4 L0.5 7 Z" fill="#9aa0a6"/></marker>'
      + '<marker id="nc5-arr-act" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto" markerUnits="userSpaceOnUse"><path d="M0.5 1 L7.2 4 L0.5 7 Z" fill="#4f8cff"/></marker>';
    svg.appendChild(defs);

    const byId = new Map(st.nodes.map((n) => [n.id, n]));

    // Edges + SVG <animateMotion> live plasma packets along active edges
    st.edges.forEach((e, ei) => {
      const a = byId.get(e.from), b = byId.get(e.to);
      if (!a || !b) return;
      const x1 = a.x + a.w / 2, y1 = a.y + a.h;
      const x2 = b.x + b.w / 2, y2 = b.y;
      const my = (y1 + y2) / 2;
      const d = `M ${x1} ${y1} C ${x1} ${my}, ${x2} ${my}, ${x2} ${y2 - 3}`;
      const eg = svgEl('g', { class: `g-edge${e.active ? ' is-feeding' : ''}` });
      eg.appendChild(svgEl('path', { d, 'marker-end': e.active ? 'url(#nc5-arr-act)' : 'url(#nc5-arr)' }));
      if (e.active && !prefersReducedMotion()) {
        const pkt = svgEl('circle', { r: 2.8, fill: '#38bdf8' });
        const am = svgEl('animateMotion', { dur: `${1.35 + ei * 0.18}s`, repeatCount: 'indefinite', path: d });
        pkt.appendChild(am);
        eg.appendChild(pkt);
      }
      svg.appendChild(eg);
    });

    // Inline Card Task Nodes
    const inlineStripe = { ok: '#22c55e', running: '#4f8cff', waiting: '#f59e0b', pending: '#64748b' };
    const inlineGlyph = { ok: 'g-ok', running: 'g-running', waiting: 'g-waiting', pending: 'g-pending' };
    st.nodes.forEach((n, idx) => {
      const g = svgEl('g', {
        class: `g-node is-dense${n.bucket === 'running' ? ' is-selected' : ''}`,
        'data-bucket': n.bucket,
        transform: `translate(${n.x},${n.y})`,
      });
      const clipId = `nc5-clip-${nc5Stage}-${n.id}`;
      const cp = svgEl('clipPath', { id: clipId });
      cp.appendChild(svgEl('rect', { width: n.w, height: n.h, rx: 7 }));
      g.appendChild(cp);
      g.appendChild(svgEl('rect', { class: 'node-bg', width: n.w, height: n.h, rx: 7 }));
      g.appendChild(svgEl('rect', { x: 0, y: 0, width: 3.5, height: n.h, fill: inlineStripe[n.bucket] || '#64748b', 'clip-path': `url(#${clipId})` }));

      const gHost = svgEl('g', { transform: 'translate(11,10)', style: `color:${inlineStripe[n.bucket] || '#9aa0a6'}` });
      populateGlyphHost(gHost, inlineGlyph[n.bucket] || 'g-pending');
      g.appendChild(gHost);

      g.appendChild(svgEl('text', { class: 'node-title', x: 28, y: 20 }, n.title));
      g.appendChild(svgEl('text', { class: 'node-sub', x: 28, y: 38 }, n.sub));

      const item = BY_KEY[n.model] || BY_KEY.h;
      const mp = svgEl('g', { class: 'node-model-pill' });
      const dim = populateBadgeG(mp, item, uiState.pack, 20, idx + 71);
      mp.setAttribute('transform', `translate(${n.w - 10 - dim.w},8)`);
      g.appendChild(mp);

      if (n.pips && n.pips.length) {
        const pg = svgEl('g', { transform: `translate(${n.w - 10 - (n.pips.length - 1) * 10 - 4},40)` });
        n.pips.forEach((v, pi) => pg.appendChild(svgEl('circle', { class: 'node-wit-pip', cx: pi * 10, cy: 0, r: 3.2, 'data-verdict': v })));
        g.appendChild(pg);
      }
      svg.appendChild(g);
    });

    restartNc5LoopRail();
  }

  function scheduleNc5Loop() {
    if (nc5Timer) { clearInterval(nc5Timer); nc5Timer = 0; }
    if (!nc5Playing || prefersReducedMotion()) return;
    nc5Timer = setInterval(() => {
      if (document.hidden) return;
      nc5Stage = (nc5Stage + 1) % NC5_STAGES.length;
      renderNc5InlineCard();
    }, 3600);
  }

  // =========================================================================
  // 11. APPEARANCE CONTROLS (Pack, Plasma Grid, Brightness, Progress)
  // =========================================================================
  function setPack(pack) {
    uiState.pack = (pack === 'elements' || pack === 'physics' || pack === 'text') ? pack : 'elements';
    document.querySelectorAll('[data-pack]').forEach((b) => {
      const on = b.dataset.pack === uiState.pack;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', String(on));
    });
    const labels = { elements: 'Elements', physics: 'Elemental (3D Gyro)', text: 'Text' };
    const pill = document.getElementById('hero-pack-pill');
    if (pill) pill.textContent = `Pack: ${labels[uiState.pack]}`;
    renderHeroGraph();
    renderNc1();
    renderNc5InlineCard();
  }

  function applyBrightness(pct) {
    uiState.brightness = Math.max(20, Math.min(200, Number(pct) || 100));
    const b = uiState.brightness / 100;
    const badgeBright = b <= 1 ? (0.45 + 0.55 * b) : (1 + (b - 1) * 0.48);
    const badgeSat = b <= 1 ? (0.25 + 0.75 * b) : (1 + (b - 1) * 0.65);
    const hi = Math.max(0, b - 1);
    const rootStyle = document.documentElement?.style;
    if (rootStyle && typeof rootStyle.setProperty === 'function') {
      rootStyle.setProperty('--plasma-brightness', b.toFixed(3));
      rootStyle.setProperty('--plasma-badge-bright', badgeBright.toFixed(3));
      rootStyle.setProperty('--plasma-badge-sat', badgeSat.toFixed(3));
      rootStyle.setProperty('--plasma-glow-blur', hi > 0.01 ? `${(hi * 7.5).toFixed(2)}px` : '0px');
      rootStyle.setProperty('--plasma-glow-mix', hi > 0.01 ? `${Math.round(hi * 58)}%` : '0%');
    }
    const slider = document.getElementById('brightness-slider');
    const resetBtn = document.getElementById('brightness-reset');
    if (slider) slider.value = String(uiState.brightness);
    if (resetBtn) resetBtn.textContent = `${uiState.brightness}%`;
    if (livingGrid) livingGrid.setBrightness(uiState.brightness);
    redrawAllGyros();
  }

  function applyBg(bgId) {
    uiState.bg = normalizeGraphBgTheme(bgId);
    const spec = LA_THEMES[uiState.bg] || LA_THEMES.krypton;
    const rootStyle = document.documentElement?.style;
    if (rootStyle && typeof rootStyle.setProperty === 'function') {
      rootStyle.setProperty('--plasma-slider-hue', spec.hue);
    }
    if (livingGrid) livingGrid.setTheme(uiState.bg);
    else {
      const surf = document.getElementById('hero-graph-surface');
      if (surf) surf.setAttribute('data-living-grid', uiState.bg);
    }
    document.querySelectorAll('[data-bg]').forEach((b) => b.classList.toggle('active', b.dataset.bg === uiState.bg));
    const pill = document.getElementById('hero-bg-pill');
    if (pill) pill.textContent = `Grid: ${spec.label}`;
  }

  // Event bindings
  document.querySelectorAll('[data-pack]').forEach((b) => b.addEventListener('click', () => setPack(b.dataset.pack)));
  document.querySelectorAll('[data-bg]').forEach((b) => b.addEventListener('click', () => applyBg(b.dataset.bg)));
  document.getElementById('brightness-slider')?.addEventListener('input', (e) => applyBrightness(e.target.value));
  document.getElementById('brightness-reset')?.addEventListener('click', () => applyBrightness(100));
  document.querySelectorAll('[data-prog]').forEach((b) => b.addEventListener('click', () => {
    uiState.prog = b.dataset.prog;
    document.querySelectorAll('[data-prog]').forEach((x) => x.classList.toggle('active', x.dataset.prog === uiState.prog));
    renderHeroProgressBar();
    renderNc5InlineCard();
  }));

  document.querySelectorAll('[data-hero-mode]').forEach((b) => b.addEventListener('click', () => {
    uiState.heroMode = b.dataset.heroMode;
    uiState.selectedNodeId = null;
    renderHeroProgressBar();
    renderHeroGraph();
  }));
  document.getElementById('btn-orient-td')?.addEventListener('click', () => { uiState.heroOrient = 'TD'; renderHeroGraph(); });
  document.getElementById('btn-orient-lr')?.addEventListener('click', () => { uiState.heroOrient = 'LR'; renderHeroGraph(); });

  document.getElementById('nc3-mode-shared')?.addEventListener('click', () => { uiState.nc3Mode = 'shared'; renderNc3(); });
  document.getElementById('nc3-mode-wt')?.addEventListener('click', () => { uiState.nc3Mode = 'wt'; renderNc3(); });
  document.querySelectorAll('[data-nc3-step]').forEach((b) => b.addEventListener('click', () => {
    uiState.nc3Step = parseInt(b.dataset.nc3Step, 10);
    renderNc3();
  }));

  document.getElementById('nc4-toggle')?.addEventListener('click', () => {
    uiState.nc4Live = !uiState.nc4Live;
    if (uiState.nc4Live && uiState.nc4Policy === 'local_only') uiState.nc4Policy = 'auto_resource';
    renderNc4();
  });
  document.querySelectorAll('[data-nc4-policy]').forEach((b) => b.addEventListener('click', () => {
    uiState.nc4Policy = b.dataset.nc4Policy;
    uiState.nc4Live = uiState.nc4Policy !== 'local_only';
    renderNc4();
  }));
  document.getElementById('nc4-heavy-btn')?.addEventListener('click', () => {
    uiState.nc4HeavySim = !uiState.nc4HeavySim;
    renderNc4();
  });

  document.querySelectorAll('[data-nc1]').forEach((b) => b.addEventListener('click', () => {
    uiState.nc1Scenario = b.dataset.nc1;
    renderNc1();
  }));

  document.querySelectorAll('[data-nc5-stage]').forEach((b) => b.addEventListener('click', () => {
    nc5Stage = Number(b.dataset.nc5Stage) || 0;
    renderNc5InlineCard();
    scheduleNc5Loop();
  }));
  document.getElementById('nc5-play-btn')?.addEventListener('click', () => {
    nc5Playing = !nc5Playing;
    renderNc5InlineCard();
    scheduleNc5Loop();
  });

  // The same signed dialogue can be carried locally or across paired hosts.
  function initFariDemo() {
    const demo = document.querySelector('.fari-demo');
    const note = document.getElementById('fari-route-note');
    const localNote = note.textContent;
    const modes = document.querySelectorAll('[data-fari-mode]');
    modes.forEach((mode) => mode.addEventListener('click', () => {
      modes.forEach((button) => {
        button.classList.toggle('active', button === mode);
        button.setAttribute('aria-pressed', String(button === mode));
      });
      demo.dataset.mode = mode.dataset.fariMode;
      const remote = demo.dataset.mode === 'remote';
      document.getElementById('fari-host').textContent = remote ? 'paired host' : 'localhost';
      note.textContent = remote
        ? 'The hosts negotiate Fari in a signed Comlink handshake. Nectere checks the remote member’s access on every turn.'
        : localNote;
    }));

    const turns = document.querySelectorAll('[data-fari-turn]');
    turns.forEach((turn) => turn.addEventListener('click', () => {
      turns.forEach((button) => button.setAttribute('aria-pressed', String(button === turn)));
      const sender = turn.querySelector('.fari-author').textContent;
      const { peer, reply } = turn.dataset;
      const args = {
        swarm_id: 'S',
        action: 'send',
        peer,
        kind: turn.querySelector('.fari-kind').textContent,
        reply_to: reply,
        text: turn.querySelector('strong').textContent,
      };
      document.getElementById('fari-args').textContent = JSON.stringify(args, null, 2);
      document.getElementById('fari-instructions').textContent =
        `Send as ${sender}. Replace S with your swarm ID.` +
        (reply ? ` Replace ${reply} with frames[0].id from the previous turn.` : '');
      document.getElementById('fari-copy-status').textContent = '';
    }));
  }

  function bindCopyButton(buttonId, sourceId, statusId, successText) {
    const source = document.getElementById(sourceId);
    const status = document.getElementById(statusId);
    document.getElementById(buttonId).addEventListener('click', async () => {
      const text = source.textContent;
      try {
        await navigator.clipboard.writeText(text);
        if (text === source.textContent) status.textContent = successText;
      } catch {
        const range = document.createRange();
        range.selectNodeContents(source);
        const selection = window.getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        status.textContent = 'Clipboard unavailable. Copy the selected text.';
      }
    });
  }

  function initSiteTheme() {
    var KEY = 'catena.siteTheme.v1';
    var root = document.documentElement;
    var btn = document.querySelector('[data-eco-theme-toggle]');
    var meta = document.getElementById('theme-color-meta');
    function getStored() {
      try {
        var v = window.localStorage.getItem(KEY);
        return v === 'light' || v === 'dark' ? v : null;
      } catch (_) {
        return null;
      }
    }
    function apply(theme, persist) {
      var resolved = theme === 'light' ? 'light' : 'dark';
      root.setAttribute('data-theme', resolved);
      if (meta) meta.setAttribute('content', resolved === 'light' ? '#f4f6fa' : '#080b13');
      if (btn) {
        btn.setAttribute('aria-pressed', resolved === 'light' ? 'true' : 'false');
        btn.textContent = resolved === 'light' ? 'Dark theme' : 'Light theme';
      }
      if (persist) {
        try { window.localStorage.setItem(KEY, resolved); } catch (_) {}
      }
    }
    var initial = getStored();
    if (!initial && window.matchMedia && window.matchMedia('(prefers-color-scheme: light)').matches) {
      initial = 'light';
    }
    apply(initial || 'dark', false);
    if (btn) {
      btn.addEventListener('click', function () {
        var isLight = root.getAttribute('data-theme') === 'light';
        apply(isLight ? 'dark' : 'light', true);
      });
    }
  }

  initSiteTheme();
  initFariDemo();
  bindCopyButton('fari-copy', 'fari-args', 'fari-copy-status', 'JSON copied.');
  bindCopyButton('copy-install-btn', 'install-cmd', 'copy-install-status',
    'Copied. Run these commands from the download directory.');

  // Keep section links clear of the sticky navigation when the tabs wrap.
  const bar = document.querySelector('.topbar');
  const syncBarHeight = () => document.documentElement.style.setProperty('--topbar-height', bar.offsetHeight + 'px');
  syncBarHeight();
  if (window.ResizeObserver) new window.ResizeObserver(syncBarHeight).observe(bar);
  const navLinks = [...document.querySelectorAll('[data-nav-sec]')];
  function highlightSection(id) {
    navLinks.forEach((link) => {
      const active = link.dataset.navSec === id;
      link.classList.toggle('active', active);
      if (active) link.setAttribute('aria-current', 'location');
      else link.removeAttribute('aria-current');
    });
  }
  navLinks.forEach((link) => link.addEventListener('click', () => highlightSection(link.dataset.navSec)));
  if (window.IntersectionObserver) {
    const io = new window.IntersectionObserver((entries) => {
      for (const e of entries) {
        if (e.isIntersecting) highlightSection(e.target.id);
      }
    }, { rootMargin: '-25% 0px -60% 0px' });
    navLinks.forEach((link) => io.observe(document.getElementById(link.dataset.navSec)));
  }
  // The hero graph above the first deep link takes its final size during boot.
  window.addEventListener('load', () => {
    const id = window.location.hash.slice(1);
    if (navLinks.some((link) => link.dataset.navSec === id)) {
      document.getElementById(id).scrollIntoView({ block: 'start', behavior: 'instant' });
      highlightSection(id);
    }
  });

  // Boot everything cleanly
  initLivingGrid();
  applyBrightness(100);
  applyBg('krypton');
  renderHeroProgressBar();
  renderHeroGraph();
  renderNc3();
  renderNc4();
  renderNc1();
  renderNc5InlineCard();
  scheduleNc5Loop();
})();
