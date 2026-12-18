(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});

  // Zero-atlas procedural 2D canvas renderer for:
  //   - Cathedral stained-glass badges (octagram, opus/rose, lancet, sonnet/trefoil, haiku/oculus)
  //   - Pro-tier Quasar Beacon (whisper frame, polar jets, Doppler accretion disk)
  //   - Scaled lightning bolt cores (flash vs. compact slim flash-lite)
  //   - Top-right corner-fold generation badge ("Next")
  // All icons stay locked to the exact 0.93*s elemental footprint (pad=0.035*s, rad=0.20*s).

  const TWO_PI = Math.PI * 2;
  const WARM = [255, 249, 232];
  const SHIMMER = 1.0;

  const clamp = (v, lo, hi) => (v < lo ? lo : v > hi ? hi : v);
  const lerp = (a, b, t) => a + (b - a) * t;
  const mixRgb = (a, e, t) => {
    const f = clamp(t, 0, 1);
    return [Math.round(lerp(a[0], e[0], f)), Math.round(lerp(a[1], e[1], f)), Math.round(lerp(a[2], e[2], f))];
  };
  const rgbA = (rgb, a) => `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${clamp(a, 0, 1).toFixed(3)})`;
  const hexRgb = (hex) => {
    const h = String(hex || '#fbbf24').replace('#', '');
    return [parseInt(h.slice(0, 2), 16) || 251, parseInt(h.slice(2, 4), 16) || 191, parseInt(h.slice(4, 6), 16) || 36];
  };
  const liftRgb = (rgb, b) => (b <= 1 ? rgb : mixRgb(rgb, [255, 255, 255], (b - 1) * 0.28));

  const HEX_CACHE = Object.create(null);
  function cachedHex(hex) {
    let v = HEX_CACHE[hex];
    if (!v) { v = hexRgb(hex); HEX_CACHE[hex] = v; }
    return v;
  }

  function roundRectPath(ctx, x, y, w, h, r) {
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') { ctx.roundRect(x, y, w, h, r); return; }
    const rr = Math.min(r, w * 0.5, h * 0.5);
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  function fillRadialHalo(ctx, cx, cy, r, stops) {
    if (r <= 0.1) return;
    const g = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
    for (let i = 0; i < stops.length; i += 1) g.addColorStop(clamp(stops[i][0], 0, 1), stops[i][1]);
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(cx, cy, r, 0, TWO_PI);
    ctx.fill();
  }

  function drawWhisperHousing(ctx, s, c1, isLight, b) {
    const pad = s * 0.035;
    const cx = s * 0.5;
    ctx.save();
    roundRectPath(ctx, pad, pad, s - pad * 2, s - pad * 2, s * 0.20);
    const vg = ctx.createRadialGradient(cx, cx, s * 0.05, cx, cx, s * 0.56);
    if (isLight) {
      vg.addColorStop(0, '#16131f');
      vg.addColorStop(0.8, '#0b0c14');
      vg.addColorStop(1, '#080910');
    } else {
      vg.addColorStop(0, '#100c14');
      vg.addColorStop(0.8, '#06060b');
      vg.addColorStop(1, '#040509');
    }
    ctx.fillStyle = vg;
    ctx.fill();
    ctx.lineWidth = Math.max(0.75, s * 0.011);
    ctx.strokeStyle = rgbA(c1, (isLight ? 0.34 : 0.24) * b);
    ctx.stroke();
    ctx.restore();
  }

  function drawSparkle(ctx, x, y, r, alpha, colRgb) {
    if (alpha <= 0.04 || r <= 0.4) return;
    ctx.save();
    ctx.translate(x, y);
    fillRadialHalo(ctx, 0, 0, r * 1.6, [
      [0, `rgba(255,253,245,${clamp(alpha * 0.95, 0, 1).toFixed(3)})`],
      [0.4, rgbA(colRgb, alpha * 0.45)],
      [1, 'rgba(0,0,0,0)'],
    ]);
    const d = r * 0.16;
    ctx.fillStyle = `rgba(255,254,248,${clamp(alpha, 0, 1).toFixed(3)})`;
    ctx.beginPath();
    ctx.moveTo(0, -r); ctx.lineTo(d, -d); ctx.lineTo(r, 0); ctx.lineTo(d, d);
    ctx.lineTo(0, r); ctx.lineTo(-d, d); ctx.lineTo(-r, 0); ctx.lineTo(-d, -d);
    ctx.closePath();
    ctx.fill();
    ctx.restore();
  }

  const CANONICAL_TIER = Object.freeze({
    octagram: 'octagram',
    'star-rose': 'octagram',
    opus: 'opus',
    rose: 'opus',
    lancet: 'lancet',
    sonnet: 'sonnet',
    trefoil: 'sonnet',
    haiku: 'haiku',
    oculus: 'haiku',
  });

  const AURAS = Object.freeze({
    octagram: Object.freeze({ c1: [168, 85, 247], c2: [250, 204, 118], tint: [253, 224, 130], rim: [251, 191, 36], seed: 0.2 }),
    opus:     Object.freeze({ c1: [249, 115, 22], c2: [251, 191, 36],  tint: [254, 215, 130], rim: [245, 185, 91], seed: 1.1 }),
    lancet:   Object.freeze({ c1: [244, 114, 182], c2: [192, 132, 252], tint: [249, 198, 228], rim: [232, 180, 210], seed: 2.3 }),
    sonnet:   Object.freeze({ c1: [251, 146, 60], c2: [253, 186, 116], tint: [254, 222, 178], rim: [240, 184, 130], seed: 3.4 }),
    haiku:    Object.freeze({ c1: [45, 212, 191], c2: [167, 243, 208], tint: [204, 251, 241], rim: [140, 224, 207], seed: 4.5 }),
  });

  const DARK_MID = [14, 8, 22];
  const DARK_EDGE = [8, 5, 14];
  const OPUS_OUTER = ['#ea580c', '#dc2626', '#d97706', '#be123c', '#f97316', '#b45309'];
  const OPUS_INNER = ['#f59e0b', '#f43f5e', '#fb923c', '#e11d48', '#fbbf24', '#ec4899'];
  const OCT_OUTER = ['#d97706', '#7c3aed', '#be123c', '#4338ca', '#b45309', '#a21caf', '#9f1239', '#4f46e5'];
  const OCT_INNER = ['#a855f7', '#e11d48', '#f59e0b', '#6366f1', '#c026d3', '#f43f5e', '#eab308', '#7c3aed'];
  const SONNET_COLS = ['#fbbf24', '#fb7185', '#fb923c'];

  function makeGlassPainter(ctx, s, t, seed, b) {
    const invS = 1 / Math.max(1, s);
    const fillPane = (hex, px, py, pr, phase) => {
      const base = cachedHex(hex);
      const wave = 0.5 + 0.5 * Math.sin((px + py) * invS * 5.6 - t * 2.55 + phase + seed * 1.9);
      const flick = 0.5 + 0.5 * Math.sin(t * 1.55 + phase * 1.8 + seed);
      const lit = clamp(wave * 0.72 + flick * 0.28, 0, 1);
      const hiMix = clamp((0.05 + lit * 0.28) * SHIMMER, 0.03, 0.44);
      const shadeMix = clamp(0.32 - lit * 0.24, 0.05, 0.36);
      const centerCol = mixRgb(base, WARM, hiMix);
      const midCol = mixRgb(base, DARK_MID, shadeMix * 0.55);
      const edgeCol = mixRgb(base, DARK_EDGE, clamp(0.56 - lit * 0.16, 0.32, 0.62));
      const rad = Math.max(2, pr);
      const g = ctx.createRadialGradient(px - rad * 0.12, py - rad * 0.12, rad * 0.06, px, py, rad);
      g.addColorStop(0, rgbA(centerCol, 0.99));
      g.addColorStop(0.58, rgbA(midCol, 0.98));
      g.addColorStop(1, rgbA(edgeCol, 0.99));
      ctx.fillStyle = g;
      ctx.fill();
    };

    const applySweeps = (R, tintRgb) => {
      ctx.save();
      ctx.globalCompositeOperation = 'screen';
      const u1 = ((t * 0.40 + seed * 0.27) % 1 + 1) % 1;
      const env1 = Math.sin(u1 * Math.PI);
      const p1 = lerp(-R * 2.1, R * 2.1, u1);
      const g1 = ctx.createLinearGradient(p1 - R * 0.44, -R * 0.44, p1 + R * 0.44, R * 0.44);
      g1.addColorStop(0, 'rgba(255,255,255,0)');
      g1.addColorStop(0.30, rgbA(tintRgb, 0.18 * env1 * SHIMMER * b));
      g1.addColorStop(0.50, `rgba(255,250,232,${clamp(0.52 * env1 * SHIMMER * b, 0, 0.78).toFixed(3)})`);
      g1.addColorStop(0.70, rgbA(tintRgb, 0.18 * env1 * SHIMMER * b));
      g1.addColorStop(1, 'rgba(255,255,255,0)');
      ctx.fillStyle = g1;
      ctx.fillRect(-R * 1.4, -R * 1.4, R * 2.8, R * 2.8);

      const u2 = ((t * 0.60 + seed * 0.61 + 0.45) % 1 + 1) % 1;
      const env2 = Math.sin(u2 * Math.PI);
      const p2 = lerp(-R * 2.2, R * 2.2, u2);
      const g2 = ctx.createLinearGradient(p2 - R * 0.16, -R * 0.28, p2 + R * 0.16, R * 0.28);
      g2.addColorStop(0, 'rgba(255,255,255,0)');
      g2.addColorStop(0.5, `rgba(255,248,225,${clamp(0.36 * env2 * SHIMMER * b, 0, 0.62).toFixed(3)})`);
      g2.addColorStop(1, 'rgba(255,255,255,0)');
      ctx.fillStyle = g2;
      ctx.fillRect(-R * 1.4, -R * 1.4, R * 2.8, R * 2.8);
      ctx.restore();
    };

    const drawGlints = (coords, tintRgb) => {
      if (s < 20) return;
      for (let i = 0; i < coords.length; i += 1) {
        const pt = coords[i];
        const tw = Math.pow(Math.max(0, Math.sin(t * 2.6 + i * 2.05 + seed * 3.1)), 3.2);
        drawSparkle(ctx, pt[0], pt[1], Math.max(1.4, s * pt[2]), tw * 0.95 * SHIMMER, tintRgb);
      }
    };

    const lead = () => {
      ctx.strokeStyle = '#0f0b14';
      ctx.lineWidth = Math.max(0.85, s * 0.022);
      ctx.lineJoin = 'round';
      ctx.lineCap = 'round';
    };

    return { fillPane, applySweeps, drawGlints, lead };
  }

  function traceOctagram(ctx, rOut, rIn) {
    ctx.beginPath();
    for (let i = 0; i < 16; i += 1) {
      const a = (i / 16) * TWO_PI - Math.PI * 0.5;
      const r = i % 2 === 0 ? rOut : rIn;
      const x = Math.cos(a) * r;
      const y = Math.sin(a) * r;
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }
    ctx.closePath();
  }

  function drawOctagram(ctx, s, t, gc, au) {
    const R = s * 0.40;
    const rIn = R * 0.60;
    ctx.strokeStyle = rgbA(au.rim, 0.36);
    ctx.lineWidth = Math.max(0.7, s * 0.013);
    ctx.beginPath(); ctx.arc(0, 0, R * 0.90, 0, TWO_PI); ctx.stroke();

    ctx.save();
    traceOctagram(ctx, R, rIn);
    ctx.clip();
    for (let i = 0; i < 16; i += 1) {
      const a0 = (i / 16) * TWO_PI - Math.PI * 0.5;
      const a1 = ((i + 1) / 16) * TWO_PI - Math.PI * 0.5;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R * 1.05, a0, a1); ctx.closePath();
      gc.fillPane(OCT_OUTER[i >> 1], Math.cos(am) * R * 0.72, Math.sin(am) * R * 0.72, R * 0.44, i * 0.42);
    }
    ctx.save();
    traceOctagram(ctx, R * 0.58, R * 0.44);
    ctx.clip();
    for (let i = 0; i < 8; i += 1) {
      const a0 = (i / 8) * TWO_PI - Math.PI * 0.5;
      const a1 = ((i + 1) / 8) * TWO_PI - Math.PI * 0.5;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R * 0.62, a0, a1); ctx.closePath();
      gc.fillPane(OCT_INNER[i], Math.cos(am) * R * 0.36, Math.sin(am) * R * 0.36, R * 0.34, i * 0.8 + 1.0);
    }
    ctx.restore();

    ctx.save();
    ctx.globalCompositeOperation = 'screen';
    const rot = -t * 1.0;
    for (let k = 0; k < 2; k += 1) {
      const a = rot + k * Math.PI;
      const rg = ctx.createRadialGradient(0, 0, 0, 0, 0, R);
      rg.addColorStop(0, 'rgba(255,248,220,0.24)');
      rg.addColorStop(1, 'rgba(250,204,118,0)');
      ctx.fillStyle = rg;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R, a - 0.28, a + 0.28); ctx.closePath(); ctx.fill();
    }
    ctx.restore();
    gc.applySweeps(R, au.tint);
    ctx.restore();

    gc.lead();
    for (let i = 0; i < 8; i += 1) {
      const a = (i / 8) * TWO_PI - Math.PI * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.lineTo(Math.cos(a) * R, Math.sin(a) * R); ctx.stroke();
    }
    traceOctagram(ctx, R * 0.58, R * 0.44); ctx.stroke();
    traceOctagram(ctx, R, rIn); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.90);
    ctx.lineWidth = Math.max(0.9, s * 0.019);
    ctx.stroke();

    ctx.beginPath(); ctx.arc(0, 0, R * 0.25, 0, TWO_PI);
    gc.fillPane('#fef9c3', 0, 0, R * 0.28, 0);
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = '#fde68a';
    ctx.lineWidth = Math.max(0.6, s * 0.012);
    ctx.stroke();
    gc.drawGlints([[0, -R * 0.92, 0.075], [R * 0.65, -R * 0.65, 0.068], [-R * 0.72, R * 0.58, 0.062], [0, 0, 0.072]], au.tint);
  }

  function drawRose(ctx, s, t, gc, au) {
    const R = s * 0.375;
    for (let i = 0; i < 12; i += 1) {
      const a0 = (i / 12) * TWO_PI;
      const a1 = ((i + 1) / 12) * TWO_PI;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R, a0, a1); ctx.closePath();
      gc.fillPane(OPUS_OUTER[i % 6], Math.cos(am) * R * 0.72, Math.sin(am) * R * 0.72, R * 0.44, i * 0.55);
    }
    for (let i = 0; i < 6; i += 1) {
      const a0 = (i / 6) * TWO_PI;
      const a1 = ((i + 1) / 6) * TWO_PI;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R * 0.56, a0, a1); ctx.closePath();
      gc.fillPane(OPUS_INNER[i], Math.cos(am) * R * 0.34, Math.sin(am) * R * 0.34, R * 0.34, i * 0.9 + 1.2);
    }
    ctx.save();
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.clip();
    ctx.save();
    ctx.globalCompositeOperation = 'screen';
    const rot = t * 1.15;
    for (let k = 0; k < 2; k += 1) {
      const a = rot + k * Math.PI;
      const rg = ctx.createRadialGradient(0, 0, R * 0.05, 0, 0, R);
      rg.addColorStop(0, 'rgba(255,248,220,0.24)');
      rg.addColorStop(0.7, 'rgba(255,220,140,0.14)');
      rg.addColorStop(1, 'rgba(255,220,140,0)');
      ctx.fillStyle = rg;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R, a - 0.30, a + 0.30); ctx.closePath(); ctx.fill();
    }
    ctx.restore();
    gc.applySweeps(R, au.tint);
    ctx.restore();

    gc.lead();
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.stroke();
    ctx.beginPath(); ctx.arc(0, 0, R * 0.56, 0, TWO_PI); ctx.stroke();
    for (let i = 0; i < 12; i += 1) {
      const a = (i / 12) * TWO_PI;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.lineTo(Math.cos(a) * R, Math.sin(a) * R); ctx.stroke();
    }
    ctx.beginPath(); ctx.arc(0, 0, R * 0.22, 0, TWO_PI);
    gc.fillPane('#fef9c3', 0, 0, R * 0.26, 0);
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.80);
    ctx.lineWidth = Math.max(0.8, s * 0.017);
    ctx.beginPath(); ctx.arc(0, 0, R + s * 0.012, 0, TWO_PI); ctx.stroke();
    gc.drawGlints([[-R * 0.62, -R * 0.58, 0.075], [R * 0.72, R * 0.28, 0.062], [0, -R * 0.02, 0.068]], au.tint);
  }

  function drawLancet(ctx, s, gc, au) {
    const w = s * 0.265;
    const h = s * 0.365;
    const traceArch = () => {
      ctx.beginPath();
      ctx.moveTo(-w, h); ctx.lineTo(-w, -h * 0.14);
      ctx.quadraticCurveTo(-w, -h * 0.80, 0, -h);
      ctx.quadraticCurveTo(w, -h * 0.80, w, -h * 0.14);
      ctx.lineTo(w, h); ctx.closePath();
    };
    ctx.save();
    traceArch();
    ctx.clip();
    ctx.beginPath(); ctx.rect(-w, -h, w * 2, h * 0.76); gc.fillPane('#f472b6', 0, -h * 0.62, h * 0.65, 0.2);
    ctx.beginPath(); ctx.rect(-w, -h * 0.24, w, h * 0.34); gc.fillPane('#db2777', -w * 0.5, -h * 0.06, w * 0.9, 0.9);
    ctx.beginPath(); ctx.rect(0, -h * 0.24, w, h * 0.34); gc.fillPane('#ec4899', w * 0.5, -h * 0.06, w * 0.9, 1.5);
    ctx.beginPath(); ctx.rect(-w, h * 0.10, w, h * 0.42); gc.fillPane('#9333ea', -w * 0.5, h * 0.30, w * 0.9, 2.2);
    ctx.beginPath(); ctx.rect(0, h * 0.10, w, h * 0.42); gc.fillPane('#7e22ce', w * 0.5, h * 0.30, w * 0.9, 2.8);
    ctx.beginPath(); ctx.rect(-w, h * 0.52, w, h * 0.50); gc.fillPane('#581c87', -w * 0.5, h * 0.74, w * 0.9, 3.5);
    ctx.beginPath(); ctx.rect(0, h * 0.52, w, h * 0.50); gc.fillPane('#4c1d95', w * 0.5, h * 0.74, w * 0.9, 4.1);
    ctx.beginPath();
    ctx.moveTo(0, -h * 0.18); ctx.lineTo(w * 0.72, h * 0.30); ctx.lineTo(0, h * 0.78); ctx.lineTo(-w * 0.72, h * 0.30);
    ctx.closePath();
    gc.fillPane('#f59e0b', 0, h * 0.30, w * 0.85, 1.8);
    gc.applySweeps(h, au.tint);
    gc.lead();
    ctx.beginPath();
    ctx.moveTo(0, -h * 0.42); ctx.lineTo(0, h);
    ctx.moveTo(-w, h * 0.08); ctx.lineTo(w, h * 0.08);
    ctx.moveTo(-w, h * 0.52); ctx.lineTo(w, h * 0.52);
    ctx.moveTo(0, -h * 0.18); ctx.lineTo(w * 0.72, h * 0.30); ctx.lineTo(0, h * 0.78); ctx.lineTo(-w * 0.72, h * 0.30);
    ctx.closePath();
    ctx.stroke();
    ctx.beginPath(); ctx.arc(0, -h * 0.42, w * 0.42, 0, TWO_PI);
    gc.fillPane('#fef3c7', 0, -h * 0.42, w * 0.45, 0.4);
    gc.lead(); ctx.stroke();
    ctx.restore();

    traceArch();
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.86);
    ctx.lineWidth = Math.max(0.9, s * 0.020);
    ctx.stroke();
    gc.drawGlints([[-w * 0.18, -h * 0.52, 0.072], [w * 0.42, h * 0.24, 0.062], [0, -h * 0.92, 0.055]], au.tint);
  }

  function drawTrefoil(ctx, s, gc, au) {
    const R = s * 0.35;
    const lobeR = R * 0.56;
    const off = R * 0.44;
    ctx.save();
    ctx.beginPath();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      ctx.moveTo(Math.cos(a) * off + lobeR, Math.sin(a) * off);
      ctx.arc(Math.cos(a) * off, Math.sin(a) * off, lobeR, 0, TWO_PI);
    }
    ctx.clip();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      const lx = Math.cos(a) * off;
      const ly = Math.sin(a) * off;
      ctx.beginPath(); ctx.arc(lx, ly, lobeR, 0, TWO_PI);
      gc.fillPane(SONNET_COLS[i], lx, ly, lobeR * 1.05, i * 1.5);
    }
    gc.applySweeps(R, au.tint);
    ctx.restore();

    gc.lead();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      ctx.beginPath(); ctx.arc(Math.cos(a) * off, Math.sin(a) * off, lobeR, 0, TWO_PI); ctx.stroke();
    }
    ctx.beginPath(); ctx.arc(0, 0, R * 0.28, 0, TWO_PI);
    gc.fillPane('#fef3c7', 0, 0, R * 0.30, 0.4);
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.85);
    ctx.lineWidth = Math.max(0.85, s * 0.018);
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      ctx.beginPath(); ctx.arc(Math.cos(a) * off, Math.sin(a) * off, lobeR, a - 1.9, a + 1.9); ctx.stroke();
    }
    gc.drawGlints([[0, -off * 1.3, 0.068], [off * 1.1, off * 0.65, 0.058]], au.tint);
  }

  function drawOculus(ctx, s, gc, au) {
    const R = s * 0.30;
    ctx.save();
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.clip();
    ctx.beginPath(); ctx.rect(-R, -R, R * 2, R * 2); gc.fillPane('#2dd4bf', 0, -R * 0.45, R, 0.3);
    ctx.beginPath();
    ctx.moveTo(-R, -R * 0.08); ctx.quadraticCurveTo(0, -R * 0.38, R, -R * 0.02);
    ctx.lineTo(R, R); ctx.lineTo(-R, R); ctx.closePath();
    gc.fillPane('#0d9488', 0, R * 0.18, R * 0.9, 1.4);
    ctx.beginPath();
    ctx.moveTo(-R, R * 0.42); ctx.quadraticCurveTo(0, R * 0.14, R, R * 0.48);
    ctx.lineTo(R, R); ctx.lineTo(-R, R); ctx.closePath();
    gc.fillPane('#115e59', 0, R * 0.68, R * 0.8, 2.5);
    ctx.beginPath(); ctx.arc(R * 0.32, -R * 0.42, R * 0.20, 0, TWO_PI);
    gc.fillPane('#fbbf24', R * 0.32, -R * 0.42, R * 0.22, 0.8);
    gc.applySweeps(R, au.tint);
    gc.lead();
    ctx.beginPath();
    ctx.moveTo(-R, -R * 0.08); ctx.quadraticCurveTo(0, -R * 0.38, R, -R * 0.02);
    ctx.moveTo(-R, R * 0.42); ctx.quadraticCurveTo(0, R * 0.14, R, R * 0.48);
    ctx.stroke();
    ctx.beginPath(); ctx.arc(R * 0.32, -R * 0.42, R * 0.20, 0, TWO_PI); ctx.stroke();
    ctx.restore();

    ctx.strokeStyle = rgbA(au.rim, 0.82);
    ctx.lineWidth = Math.max(0.85, s * 0.018);
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.stroke();
    gc.drawGlints([[R * 0.32, -R * 0.42, 0.064], [-R * 0.48, R * 0.18, 0.052]], au.tint);
  }

  const hasFullCtx = (ctx) => Boolean(
    ctx && typeof ctx.createRadialGradient === 'function'
    && typeof ctx.createLinearGradient === 'function'
    && typeof ctx.clip === 'function'
    && typeof ctx.ellipse === 'function'
    && typeof ctx.quadraticCurveTo === 'function'
    && typeof ctx.save === 'function'
    && typeof ctx.translate === 'function'
    && typeof ctx.rotate === 'function'
  );

  function drawCathedral(ctx, s, key, t, isLight, bright) {
    const tier = CANONICAL_TIER[String(key || '').toLowerCase()];
    if (!tier || !hasFullCtx(ctx)) return false;
    const au = AURAS[tier];
    const b = clamp(Number(bright) > 0 ? Number(bright) : 1, 0.2, 2.0);
    const tm = Number.isFinite(t) ? t : 0;
    const cx = s * 0.5;
    const cy = s * 0.5;

    drawWhisperHousing(ctx, s, liftRgb(au.c1, b), Boolean(isLight), b);
    ctx.save();
    roundRectPath(ctx, s * 0.042, s * 0.042, s * 0.916, s * 0.916, s * 0.19);
    ctx.clip();

    const auraPulse = 0.24 + 0.14 * Math.sin(tm * 1.9 + au.seed) * SHIMMER;
    fillRadialHalo(ctx, cx, cy, s * 0.48, [
      [0, rgbA(au.c1, auraPulse * b)],
      [0.55, rgbA(au.c2, auraPulse * 0.45 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    ctx.save();
    ctx.translate(cx, cy);
    const gc = makeGlassPainter(ctx, s, tm, au.seed, b);
    if (tier === 'octagram') drawOctagram(ctx, s, tm, gc, au);
    else if (tier === 'opus') drawRose(ctx, s, tm, gc, au);
    else if (tier === 'lancet') drawLancet(ctx, s, gc, au);
    else if (tier === 'sonnet') drawTrefoil(ctx, s, gc, au);
    else drawOculus(ctx, s, gc, au);
    ctx.restore();
    ctx.restore();
    return true;
  }

  function drawQuasar(ctx, s, t, isLight, bright) {
    if (!hasFullCtx(ctx)) return false;
    const b = clamp(Number(bright) > 0 ? Number(bright) : 1, 0.2, 2.0);
    const tm = Number.isFinite(t) ? t : 0;
    const cx = s * 0.5;
    const cy = s * 0.5;
    const gold = [245, 178, 52];
    const goldHi = [254, 232, 138];
    const core = [255, 252, 240];
    const sky = [96, 185, 255];
    const iris = [148, 128, 255];

    drawWhisperHousing(ctx, s, liftRgb(gold, b), Boolean(isLight), b);
    ctx.save();
    roundRectPath(ctx, s * 0.042, s * 0.042, s * 0.916, s * 0.916, s * 0.19);
    ctx.clip();

    fillRadialHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(gold, (0.34 + 0.06 * Math.sin(tm * 2.2)) * b)],
      [0.5, rgbA(sky, 0.15 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(-0.52);
    for (let di = 0; di < 2; di += 1) {
      const dir = di === 0 ? -1 : 1;
      const jLen = s * (0.43 + 0.025 * Math.sin(tm * 3.1 + dir));
      const jg = ctx.createLinearGradient(0, 0, 0, dir * jLen);
      jg.addColorStop(0, rgbA(core, 0.98));
      jg.addColorStop(0.28, rgbA(sky, 0.76));
      jg.addColorStop(0.7, rgbA(iris, 0.28));
      jg.addColorStop(1, 'rgba(0,0,0,0)');
      ctx.fillStyle = jg;
      ctx.beginPath();
      ctx.moveTo(-s * 0.022, 0); ctx.lineTo(s * 0.022, 0);
      ctx.lineTo(s * 0.056, dir * jLen); ctx.lineTo(-s * 0.056, dir * jLen);
      ctx.closePath();
      ctx.fill();
    }

    const rx = s * 0.36;
    const ry = s * 0.105;
    ctx.strokeStyle = rgbA(gold, 0.68);
    ctx.lineWidth = Math.max(2.0, s * 0.055);
    ctx.beginPath(); ctx.ellipse(0, 0, rx, ry, 0, Math.PI, TWO_PI); ctx.stroke();
    ctx.strokeStyle = rgbA(goldHi, 0.92);
    ctx.lineWidth = Math.max(1.0, s * 0.022);
    ctx.beginPath(); ctx.ellipse(0, 0, rx * 0.78, ry * 0.78, 0, Math.PI, TWO_PI); ctx.stroke();

    const pAng = tm * 2.1;
    if (Math.sin(pAng) < 0) {
      drawSparkle(ctx, Math.cos(pAng) * rx * 0.9, Math.sin(pAng) * ry * 0.9, Math.max(1.5, s * 0.055), 0.75, goldHi);
    }

    const er = s * 0.145;
    ctx.strokeStyle = rgbA(goldHi, 0.90);
    ctx.lineWidth = Math.max(1.1, s * 0.024);
    ctx.beginPath(); ctx.arc(0, 0, er, 0, TWO_PI); ctx.stroke();
    ctx.fillStyle = '#04050a';
    ctx.beginPath(); ctx.arc(0, 0, er * 0.82, 0, TWO_PI); ctx.fill();

    const shift = Math.sin(tm * 1.4) * 0.14;
    const fg = ctx.createLinearGradient(-rx, 0, rx, 0);
    fg.addColorStop(0, rgbA(gold, 0.38));
    fg.addColorStop(clamp(0.32 + shift, 0.12, 0.80), rgbA(core, 0.99));
    fg.addColorStop(clamp(0.68 + shift * 0.5, 0.25, 0.92), rgbA(goldHi, 0.96));
    fg.addColorStop(1, rgbA(gold, 0.42));
    ctx.strokeStyle = fg;
    ctx.lineWidth = Math.max(2.4, s * 0.064);
    ctx.lineCap = 'round';
    ctx.beginPath(); ctx.ellipse(0, 0, rx, ry, 0, 0.05, Math.PI - 0.05); ctx.stroke();
    ctx.strokeStyle = rgbA(core, 0.96);
    ctx.lineWidth = Math.max(1.0, s * 0.022);
    ctx.beginPath(); ctx.ellipse(0, 0, rx * 0.86, ry * 0.86, 0, 0.15, Math.PI - 0.15); ctx.stroke();

    if (Math.sin(pAng) >= 0) {
      drawSparkle(ctx, Math.cos(pAng) * rx * 0.9, Math.sin(pAng) * ry * 0.9, Math.max(1.8, s * 0.068), 0.95, core);
    }
    ctx.restore();
    ctx.restore();
    return true;
  }

  function drawBolt(ctx, cx, cy, s, c1, c2, core, coreHex, isLite) {
    if (!ctx || typeof ctx.createRadialGradient !== 'function' || typeof ctx.createLinearGradient !== 'function') return false;
    const sc = isLite ? 0.70 : 1.02;
    const w = s * (isLite ? 0.27 : 0.36) * sc;
    const h = s * 0.56 * sc;
    const x0 = cx - w * 0.5;
    const y0 = cy - h * 0.5;
    const ga = isLite ? 0.68 : 1.0;

    fillRadialHalo(ctx, cx, cy, s * 0.34 * sc, [
      [0, rgbA(core, 0.88 * ga)],
      [0.42, rgbA(c2, 0.50 * ga)],
      [0.75, rgbA(c1, 0.18 * ga)],
      [1, rgbA(c1, 0)],
    ]);
    ctx.beginPath();
    if (isLite) {
      ctx.moveTo(x0 + 0.62 * w, y0);
      ctx.lineTo(x0 + 0.04 * w, y0 + 0.52 * h);
      ctx.lineTo(x0 + 0.44 * w, y0 + 0.52 * h);
      ctx.lineTo(x0 + 0.28 * w, y0 + h);
      ctx.lineTo(x0 + 0.96 * w, y0 + 0.44 * h);
      ctx.lineTo(x0 + 0.54 * w, y0 + 0.44 * h);
    } else {
      ctx.moveTo(x0 + 0.58 * w, y0);
      ctx.lineTo(x0, y0 + 0.56 * h);
      ctx.lineTo(x0 + 0.45 * w, y0 + 0.56 * h);
      ctx.lineTo(x0 + 0.36 * w, y0 + h);
      ctx.lineTo(x0 + w, y0 + 0.42 * h);
      ctx.lineTo(x0 + 0.54 * w, y0 + 0.42 * h);
    }
    ctx.closePath();
    const grad = ctx.createLinearGradient(cx, y0, cx, y0 + h);
    grad.addColorStop(0, coreHex);
    grad.addColorStop(0.5, rgbA(c2, 0.98));
    grad.addColorStop(1, rgbA(c1, 0.94));
    ctx.fillStyle = grad;
    ctx.fill();
    ctx.lineWidth = Math.max(0.5, s * 0.018);
    ctx.strokeStyle = rgbA(core, 0.84);
    ctx.stroke();
    return true;
  }

  function drawCornerFold(ctx, s, accentRgb) {
    if (!ctx || typeof ctx.beginPath !== 'function' || typeof ctx.clip !== 'function') return false;
    const ac = Array.isArray(accentRgb) ? accentRgb : cachedHex(accentRgb || '#fbbf24');
    const pad = s * 0.035;
    const leg = s * 0.34;
    ctx.save();
    roundRectPath(ctx, pad, pad, s - pad * 2, s - pad * 2, s * 0.20);
    ctx.clip();
    ctx.fillStyle = rgbA(ac, 0.94);
    ctx.beginPath();
    ctx.moveTo(s - pad - leg, pad);
    ctx.lineTo(s - pad, pad);
    ctx.lineTo(s - pad, pad + leg);
    ctx.closePath();
    ctx.fill();
    ctx.strokeStyle = '#fffbeb';
    ctx.lineWidth = Math.max(0.7, s * 0.016);
    ctx.beginPath();
    ctx.moveTo(s - pad - leg, pad);
    ctx.lineTo(s - pad, pad + leg);
    ctx.stroke();
    if (s >= 24) {
      const px = s - pad - leg * 0.30;
      const py = pad + leg * 0.30;
      const pr = s * 0.044;
      ctx.strokeStyle = '#090c14';
      ctx.lineWidth = Math.max(1.0, s * 0.025);
      ctx.lineCap = 'round';
      ctx.beginPath();
      ctx.moveTo(px - pr, py); ctx.lineTo(px + pr, py);
      ctx.moveTo(px, py - pr); ctx.lineTo(px, py + pr);
      ctx.stroke();
    }
    ctx.restore();
    return true;
  }

  const api = {
    draw: drawCathedral,
    drawQuasar,
    drawBolt,
    drawCornerFold,
    isCathedralKey: (k) => Boolean(CANONICAL_TIER[String(k || '').toLowerCase()]),
  };
  N._graphCathedral = api;
  N.cathedral = api;
})(window);
