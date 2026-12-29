(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});

  // Zero-atlas procedural 2D canvas + static SVG renderer for xAI (Grok,
  // Composer), open-weights provider emblems (DeepSeek, Qwen, Kimi, GLM,
  // MiniMax, Mistral, Llama, Gemma, GPT-OSS, Nemotron), neutral 3P fallback,
  // and their 24x24 corner provider chits.
  // Locked to the exact 0.93*s elemental footprint (pad=0.035*s, rad=0.20*s).
  // Uses only standard Canvas 2D path primitives (no Path2D, no shadowBlur,
  // no per-frame raster atlases) so it remains fast and safe on minimal stubs.

  const TWO_PI = Math.PI * 2;
  const clamp = (v, lo, hi) => (v < lo ? lo : v > hi ? hi : v);
  const lerp = (a, b, t) => a + (b - a) * t;
  const mixRgb = (a, b, t) => {
    const f = clamp(t, 0, 1);
    return [
      Math.round(lerp(a[0], b[0], f)),
      Math.round(lerp(a[1], b[1], f)),
      Math.round(lerp(a[2], b[2], f)),
    ];
  };
  const liftRgb = (rgb, b) => (b <= 1 ? rgb : mixRgb(rgb, [255, 255, 255], (b - 1) * 0.28));
  const rgbA = (rgb, a) => `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${clamp(a, 0, 1).toFixed(3)})`;
  const hexRgb = (hex) => {
    const h = String(hex || '#94a3b8').replace('#', '');
    return [parseInt(h.slice(0, 2), 16) || 0, parseInt(h.slice(2, 4), 16) || 0, parseInt(h.slice(4, 6), 16) || 0];
  };

  const EMBLEM_PROVIDERS = Object.freeze({
    grok: 'xai',
    'grok-heavy': 'xai',
    'grok-fast': 'xai',
    composer: 'xai',
    'composer-fast': 'xai',
    deepseek: 'deepseek',
    'deepseek-fast': 'deepseek',
    qwen: 'qwen',
    kimi: 'kimi',
    glm: 'glm',
    minimax: 'minimax',
    mistral: 'mistral',
    llama: 'meta',
    gemma: 'gemini',
    'gpt-oss': 'openai',
    nemotron: 'nvidia',
  });

  const EXTRA_CHITS = Object.freeze({
    xai: true,
    deepseek: true,
    qwen: true,
    kimi: true,
    glm: true,
    minimax: true,
    mistral: true,
    meta: true,
    nvidia: true,
    local: true,
  });

  const isEmblemKey = (k) => Boolean(k && Object.prototype.hasOwnProperty.call(EMBLEM_PROVIDERS, String(k).toLowerCase()));
  const defaultProviderForKey = (k) => (k ? (EMBLEM_PROVIDERS[String(k).toLowerCase()] || '') : '');
  const hasChit = (provider) => Boolean(provider && EXTRA_CHITS[String(provider).toLowerCase()]);

  const hasFullCtx = (ctx) => Boolean(
    ctx && typeof ctx.createRadialGradient === 'function'
    && typeof ctx.createLinearGradient === 'function'
    && typeof ctx.clip === 'function'
    && typeof ctx.ellipse === 'function'
    && typeof ctx.quadraticCurveTo === 'function'
    && typeof ctx.bezierCurveTo === 'function'
    && typeof ctx.save === 'function'
    && typeof ctx.translate === 'function'
    && typeof ctx.rotate === 'function'
  );

  function rrPath(ctx, x, y, w, h, r) {
    ctx.beginPath();
    const rr = Math.min(r, w * 0.5, h * 0.5);
    if (typeof ctx.roundRect === 'function') { ctx.roundRect(x, y, w, h, rr); return; }
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  function fillHalo(ctx, cx, cy, r, stops) {
    if (r <= 0.1) return;
    const g = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
    for (let i = 0; i < stops.length; i += 1) g.addColorStop(clamp(stops[i][0], 0, 1), stops[i][1]);
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(cx, cy, r, 0, TWO_PI);
    ctx.fill();
  }

  function drawSparkle(ctx, x, y, r, alpha, colRgb) {
    if (alpha <= 0.03 || r <= 0.35) return;
    ctx.save();
    ctx.translate(x, y);
    fillHalo(ctx, 0, 0, r * 1.65, [
      [0, `rgba(255,254,250,${clamp(alpha * 0.95, 0, 1).toFixed(3)})`],
      [0.42, rgbA(colRgb, alpha * 0.45)],
      [1, 'rgba(0,0,0,0)'],
    ]);
    const d = r * 0.17;
    ctx.fillStyle = `rgba(255,254,250,${clamp(alpha, 0, 1).toFixed(3)})`;
    ctx.beginPath();
    ctx.moveTo(0, -r); ctx.lineTo(d, -d); ctx.lineTo(r, 0); ctx.lineTo(d, d);
    ctx.lineTo(0, r); ctx.lineTo(-d, d); ctx.lineTo(-r, 0); ctx.lineTo(-d, -d);
    ctx.closePath();
    ctx.fill();
    ctx.restore();
  }

  function drawHousing(ctx, s, rimRgb, b, bgInner, bgOuter, rimAlpha) {
    const pad = s * 0.035;
    const cx = s * 0.5;
    ctx.save();
    rrPath(ctx, pad, pad, s - pad * 2, s - pad * 2, s * 0.20);
    const vg = ctx.createRadialGradient(cx, cx, s * 0.04, cx, cx, s * 0.58);
    vg.addColorStop(0, bgInner);
    vg.addColorStop(0.78, bgOuter);
    vg.addColorStop(1, '#030408');
    ctx.fillStyle = vg;
    ctx.fill();
    ctx.lineWidth = Math.max(0.8, s * 0.014) * (1 + Math.max(0, b - 1) * 0.16);
    ctx.strokeStyle = rgbA(liftRgb(rimRgb, b), rimAlpha * b);
    ctx.stroke();
    ctx.restore();
  }

  function clipHousing(ctx, s) {
    rrPath(ctx, s * 0.042, s * 0.042, s * 0.916, s * 0.916, s * 0.19);
    ctx.clip();
  }

  function tracePoly(ctx, pts) {
    ctx.beginPath();
    ctx.moveTo(pts[0][0], pts[0][1]);
    for (let i = 1; i < pts.length; i += 1) ctx.lineTo(pts[i][0], pts[i][1]);
    ctx.closePath();
  }

  function traceWhale(ctx) {
    ctx.beginPath();
    ctx.moveTo(20.2, 11.7);
    ctx.bezierCurveTo(20.2, 16.5, 16.2, 19.2, 11.4, 19.2);
    ctx.bezierCurveTo(7.4, 19.2, 4.6, 16.8, 4.4, 13.6);
    ctx.bezierCurveTo(2.8, 13.2, 2.0, 11.7, 2.4, 10.2);
    ctx.bezierCurveTo(3.4, 10.9, 4.5, 10.9, 5.3, 10.4);
    ctx.bezierCurveTo(5.0, 9.0, 5.9, 7.6, 7.2, 7.1);
    ctx.bezierCurveTo(7.1, 8.3, 7.7, 9.1, 8.6, 9.5);
    ctx.bezierCurveTo(10.0, 7.1, 12.8, 5.9, 15.7, 6.3);
    ctx.bezierCurveTo(18.5, 6.8, 20.2, 8.9, 20.2, 11.7);
    ctx.closePath();
  }

  /* ==================== ORBITAL CANVAS RENDERERS ==================== */

  function drawGrok(ctx, s, t, b, tier) {
    const cx = s * 0.5, cy = s * 0.5;
    const isHeavy = tier === 'heavy';
    const isFast = tier === 'fast';
    const rim = isHeavy ? [199, 210, 254] : [226, 232, 240];
    const accent = isHeavy ? [165, 180, 252] : [203, 213, 225];
    const pure = [255, 255, 255];

    drawHousing(ctx, s, rim, b, '#101219', '#030407', isFast ? 0.28 : 0.36);
    ctx.save();
    clipHousing(ctx, s);

    const pulse = 0.5 + 0.5 * Math.sin(t * (isFast ? 3.2 : 2.1));
    fillHalo(ctx, cx, cy, s * (isFast ? 0.40 : 0.48), [
      [0, rgbA(accent, (isFast ? 0.16 : 0.22 + 0.05 * pulse) * b)],
      [0.52, rgbA(rim, (isFast ? 0.06 : 0.10) * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    if (!isFast && s >= 24) {
      const count = isHeavy ? 8 : 5;
      for (let i = 0; i < count; i += 1) {
        const a = t * (0.45 + (i % 3) * 0.18) + i * 1.27;
        const dist = s * (0.29 + 0.09 * Math.sin(i * 2.1 + t * 0.8));
        const px = cx + Math.cos(a) * dist;
        const py = cy + Math.sin(a) * dist * 0.82;
        const alpha = (0.35 + 0.45 * (0.5 + 0.5 * Math.sin(t * 2.6 + i * 1.9))) * b;
        ctx.fillStyle = rgbA(i % 2 ? pure : accent, alpha);
        ctx.beginPath();
        ctx.arc(px, py, Math.max(0.55, s * 0.014), 0, TWO_PI);
        ctx.fill();
      }
    }

    const R = s * (isHeavy ? 0.275 : isFast ? 0.22 : 0.255);
    if (isHeavy) {
      ctx.save();
      ctx.translate(cx, cy);
      ctx.rotate(-0.68 + Math.sin(t * 0.45) * 0.06);
      ctx.strokeStyle = rgbA(accent, 0.50 * b);
      ctx.lineWidth = Math.max(0.8, s * 0.022);
      ctx.beginPath();
      ctx.ellipse(0, 0, s * 0.37, s * 0.14, 0, Math.PI * 0.92, TWO_PI + 0.25);
      ctx.stroke();
      ctx.restore();
    }

    ctx.strokeStyle = rgbA(rim, (isFast ? 0.18 : 0.28) * b);
    ctx.lineWidth = Math.max(0.6, s * 0.014);
    ctx.beginPath();
    ctx.arc(cx, cy, R * 1.18, 0, TWO_PI);
    ctx.stroke();

    // Open singularity C-ring (clockwise 0.24 -> 2pi - 0.88 leaves upper-right exit gap).
    const rot = t * (isFast ? 0.9 : 0.52);
    const ringW = Math.max(isFast ? 1.8 : 2.3, s * (isFast ? 0.068 : 0.088));
    const rg = ctx.createLinearGradient(
      cx + Math.cos(rot - 2.2) * R * 1.3, cy + Math.sin(rot - 2.2) * R * 1.3,
      cx + Math.cos(rot + 0.9) * R * 1.3, cy + Math.sin(rot + 0.9) * R * 1.3
    );
    rg.addColorStop(0, rgbA(pure, 0.98));
    rg.addColorStop(0.45, rgbA(rim, 0.88));
    rg.addColorStop(0.82, rgbA(accent, isHeavy ? 0.72 : 0.48));
    rg.addColorStop(1, rgbA(pure, 0.92));
    ctx.save();
    ctx.lineCap = 'round';
    ctx.strokeStyle = rg;
    ctx.lineWidth = ringW;
    ctx.beginPath();
    ctx.arc(cx, cy, R, 0.24, TWO_PI - 0.88);
    ctx.stroke();

    ctx.fillStyle = '#030407';
    ctx.beginPath();
    ctx.arc(cx, cy, R - ringW * 0.42, 0, TWO_PI);
    ctx.fill();
    ctx.strokeStyle = rgbA(pure, 0.22 * b);
    ctx.lineWidth = Math.max(0.5, s * 0.01);
    ctx.stroke();
    ctx.restore();

    if (isFast) {
      ctx.save();
      ctx.strokeStyle = rgbA(accent, 0.48 * b);
      ctx.lineWidth = Math.max(0.8, s * 0.022);
      ctx.lineCap = 'round';
      ctx.beginPath();
      ctx.moveTo(s * 0.16, s * 0.70);
      ctx.quadraticCurveTo(s * 0.36, s * 0.56, s * 0.62, s * 0.28);
      ctx.stroke();
      ctx.restore();
    }

    // Soft additive bloom behind the relativistic diagonal slash (no shadowBlur).
    fillHalo(ctx, s * 0.56, s * 0.44, s * 0.30, [
      [0, rgbA(pure, (0.20 + 0.08 * pulse) * b)],
      [1, 'rgba(255,255,255,0)'],
    ]);
    const sg = ctx.createLinearGradient(s * 0.16, s * 0.82, s * 0.86, s * 0.14);
    sg.addColorStop(0, rgbA(accent, 0.56));
    sg.addColorStop(0.32, rgbA(rim, 0.94));
    sg.addColorStop(0.68, rgbA(pure, 1.0));
    sg.addColorStop(1, rgbA(pure, 0.98));
    ctx.fillStyle = sg;
    ctx.beginPath();
    if (isFast) {
      ctx.moveTo(s * 0.14, s * 0.84);
      ctx.quadraticCurveTo(s * 0.48, s * 0.55, s * 0.87, s * 0.13);
      ctx.quadraticCurveTo(s * 0.60, s * 0.58, s * 0.24, s * 0.86);
    } else {
      ctx.moveTo(s * 0.17, s * 0.81);
      ctx.quadraticCurveTo(s * 0.46, s * 0.55, s * 0.84, s * 0.16);
      ctx.quadraticCurveTo(s * 0.61, s * 0.59, s * 0.28, s * 0.84);
    }
    ctx.closePath();
    ctx.fill();

    if (isHeavy) {
      ctx.save();
      ctx.translate(cx, cy);
      ctx.rotate(-0.68 + Math.sin(t * 0.45) * 0.06);
      ctx.strokeStyle = rgbA(pure, 0.78 * b);
      ctx.lineWidth = Math.max(0.85, s * 0.024);
      ctx.beginPath();
      ctx.ellipse(0, 0, s * 0.37, s * 0.14, 0, 0.12, Math.PI * 0.88);
      ctx.stroke();
      ctx.restore();
    }

    if (s >= 22) {
      drawSparkle(ctx, s * 0.81, s * 0.19, s * (0.06 + 0.025 * pulse), (0.65 + 0.3 * pulse) * b, isHeavy ? accent : pure);
    }
    ctx.restore();
  }

  function drawComposer(ctx, s, t, b, isFast) {
    const cx = s * 0.5, cy = s * 0.5;
    // Bright pearl-silver-ice rim stays crisp against the M10 Titanium backdrop.
    const rim = isFast ? [125, 211, 252] : [203, 213, 225];
    const hi = [241, 245, 249];
    const ice = isFast ? [34, 211, 238] : [96, 165, 250];
    const ind = [129, 140, 248];

    drawHousing(ctx, s, rim, b, '#0a101d', '#04060c', isFast ? 0.30 : 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.48, [
      [0, rgbA(ice, (0.26 + 0.06 * Math.sin(t * 2.2)) * b)],
      [0.55, rgbA(ind, 0.10 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const r = s * (isFast ? 0.315 : 0.345);
    const dx = r * 0.866;
    const dy = r * 0.5;
    const y0 = cy + Math.sin(t * (isFast ? 2.8 : 1.6)) * s * 0.015;
    const top = [cx, y0 - r], tr = [cx + dx, y0 - dy], br = [cx + dx, y0 + dy];
    const bot = [cx, y0 + r], bl = [cx - dx, y0 + dy], tl = [cx - dx, y0 - dy];
    const mid = [cx, y0];

    ctx.strokeStyle = rgbA(ice, 0.28 * b);
    ctx.lineWidth = Math.max(0.6, s * 0.013);
    ctx.beginPath();
    ctx.moveTo(top[0], top[1]); ctx.lineTo(bot[0], bot[1]);
    ctx.moveTo(tl[0], tl[1]); ctx.lineTo(br[0], br[1]);
    ctx.moveTo(tr[0], tr[1]); ctx.lineTo(bl[0], bl[1]);
    ctx.stroke();

    tracePoly(ctx, [top, tr, mid, tl]);
    const tg = ctx.createLinearGradient(cx - dx, y0 - r, cx + dx, y0);
    tg.addColorStop(0, rgbA(hi, 0.96));
    tg.addColorStop(0.65, rgbA(rim, 0.78));
    tg.addColorStop(1, rgbA(ice, 0.62));
    ctx.fillStyle = tg;
    ctx.fill();

    tracePoly(ctx, [tl, mid, bot, bl]);
    const lg = ctx.createLinearGradient(cx - dx, y0 - dy, cx, y0 + r);
    lg.addColorStop(0, 'rgba(30,41,66,0.92)');
    lg.addColorStop(1, 'rgba(9,13,24,0.96)');
    ctx.fillStyle = lg;
    ctx.fill();

    tracePoly(ctx, [mid, tr, br, bot]);
    const rg = ctx.createLinearGradient(cx, y0, cx + dx, y0 + r);
    rg.addColorStop(0, rgbA(ice, 0.54));
    rg.addColorStop(0.55, 'rgba(56,86,138,0.78)');
    rg.addColorStop(1, 'rgba(19,28,48,0.92)');
    ctx.fillStyle = rg;
    ctx.fill();

    ctx.save();
    tracePoly(ctx, [top, tr, br, bot, bl, tl]);
    ctx.clip();
    const u = ((t * (isFast ? 0.65 : 0.36)) % 1 + 1) % 1;
    const sx = lerp(cx - r * 1.6, cx + r * 1.6, u);
    const swg = ctx.createLinearGradient(sx - r * 0.4, y0 - r, sx + r * 0.4, y0 + r);
    swg.addColorStop(0, 'rgba(255,255,255,0)');
    swg.addColorStop(0.5, `rgba(255,255,255,${(0.42 * Math.sin(u * Math.PI)).toFixed(3)})`);
    swg.addColorStop(1, 'rgba(255,255,255,0)');
    ctx.fillStyle = swg;
    ctx.fillRect(0, 0, s, s);
    ctx.restore();

    ctx.lineJoin = 'round';
    ctx.lineCap = 'round';
    tracePoly(ctx, [top, tr, br, bot, bl, tl]);
    ctx.strokeStyle = rgbA(hi, 0.90);
    ctx.lineWidth = Math.max(0.9, s * 0.021);
    ctx.stroke();
    ctx.beginPath();
    ctx.moveTo(tl[0], tl[1]); ctx.lineTo(mid[0], mid[1]); ctx.lineTo(tr[0], tr[1]);
    ctx.moveTo(mid[0], mid[1]); ctx.lineTo(bot[0], bot[1]);
    ctx.strokeStyle = rgbA(hi, 0.74);
    ctx.lineWidth = Math.max(0.75, s * 0.017);
    ctx.stroke();

    const cr = r * (0.27 + 0.03 * Math.sin(t * 2.8));
    tracePoly(ctx, [[cx, y0 - cr], [cx + cr * 0.86, y0 - cr * 0.2], [cx, y0 + cr], [cx - cr * 0.86, y0 - cr * 0.2]]);
    ctx.fillStyle = rgbA(hi, 0.96);
    ctx.fill();
    drawSparkle(ctx, cx, y0, Math.max(1.5, s * 0.068), 0.85 * b, ice);
    if (isFast && s >= 22) drawSparkle(ctx, tr[0], tr[1], s * 0.055, 0.9 * b, hi);
    ctx.restore();
  }

  function drawDeepSeek(ctx, s, t, b, isFast) {
    const cx = s * 0.5, cy = s * 0.5;
    const cobalt = isFast ? [59, 130, 246] : [77, 107, 254];
    const cyan = isFast ? [56, 189, 248] : [96, 165, 250];
    const aqua = [186, 230, 253];

    drawHousing(ctx, s, cobalt, b, '#081838', '#030816', isFast ? 0.30 : 0.40);
    ctx.save();
    clipHousing(ctx, s);

    const shaft = ctx.createLinearGradient(s * 0.25, 0, s * 0.72, s);
    shaft.addColorStop(0, rgbA(cyan, 0.24 * b));
    shaft.addColorStop(0.55, rgbA(cobalt, 0.08 * b));
    shaft.addColorStop(1, 'rgba(0,0,0,0)');
    ctx.fillStyle = shaft;
    ctx.fillRect(0, 0, s, s);

    const ringCount = isFast ? 1 : 2;
    for (let i = 0; i < ringCount; i += 1) {
      const u = ((t * (isFast ? 0.75 : 0.44) + i * 0.5) % 1 + 1) % 1;
      ctx.strokeStyle = rgbA(cyan, (1 - u) * 0.46 * b);
      ctx.lineWidth = Math.max(0.7, s * 0.016);
      ctx.beginPath();
      ctx.arc(s * 0.54, s * 0.50, s * (0.14 + u * 0.32), 0, TWO_PI);
      ctx.stroke();
    }

    if (s >= 24) {
      for (let i = 0; i < 4; i += 1) {
        const mx = s * (0.20 + i * 0.21 + 0.03 * Math.sin(t + i * 2));
        const my = s * (((0.88 - (t * 0.09 + i * 0.27)) % 0.78 + 0.78) % 0.78 + 0.10);
        ctx.fillStyle = rgbA(aqua, 0.55 * b);
        ctx.beginPath();
        ctx.arc(mx, my, Math.max(0.6, s * 0.015), 0, TWO_PI);
        ctx.fill();
      }
    }

    const bob = Math.sin(t * (isFast ? 3.0 : 1.75)) * s * 0.022;
    fillHalo(ctx, cx, cy + bob, s * 0.38, [
      [0, rgbA(cobalt, 0.36 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);
    ctx.save();
    ctx.translate(cx, cy + bob);
    ctx.rotate(Math.sin(t * (isFast ? 3.0 : 1.75) - 0.6) * 0.05);
    const sc = s * (isFast ? 0.034 : 0.038);
    ctx.scale(sc, sc);
    ctx.translate(-11.4, -12.6);

    const wg = ctx.createLinearGradient(3, 6, 20, 19);
    wg.addColorStop(0, rgbA(aqua, 0.96));
    wg.addColorStop(0.38, rgbA(cyan, 0.98));
    wg.addColorStop(1, rgbA(cobalt, 0.98));
    traceWhale(ctx);
    ctx.fillStyle = wg;
    ctx.fill();
    ctx.strokeStyle = rgbA(aqua, 0.75);
    ctx.lineWidth = 0.55;
    ctx.stroke();

    ctx.fillStyle = '#06132d';
    ctx.beginPath(); ctx.arc(15.5, 11.0, 1.15, 0, TWO_PI); ctx.fill();
    ctx.fillStyle = '#ffffff';
    ctx.beginPath(); ctx.arc(15.8, 10.6, 0.42, 0, TWO_PI); ctx.fill();

    ctx.strokeStyle = rgbA(aqua, 0.85);
    ctx.lineWidth = 1.05;
    ctx.lineCap = 'round';
    ctx.beginPath();
    ctx.moveTo(11.4, 15.8);
    ctx.quadraticCurveTo(14.5, 16.2, 17.0, 14.0);
    ctx.stroke();
    ctx.restore();
    ctx.restore();
  }

  function drawQwen(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const iris = [124, 108, 255], vio = [168, 85, 247], lil = [233, 213, 255];
    drawHousing(ctx, s, iris, b, '#130d2b', '#05040d', 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(iris, 0.30 * b)],
      [0.55, rgbA(vio, 0.14 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(t * 0.32);
    const R = s * 0.365, rIn = R * 0.34;
    for (let i = 0; i < 6; i += 1) {
      const a0 = (i / 6) * TWO_PI - Math.PI / 2;
      const a1 = a0 + Math.PI / 6;
      const a2 = a0 + Math.PI / 3;
      const shimmer = 0.5 + 0.5 * Math.sin(t * 2.2 - i * 1.05);
      const x1 = Math.cos(a0) * R, y1 = Math.sin(a0) * R;
      const x2 = Math.cos(a1) * R * 0.88, y2 = Math.sin(a1) * R * 0.88;
      const x3 = Math.cos(a2) * rIn * 1.05, y3 = Math.sin(a2) * rIn * 1.05;
      const x4 = Math.cos(a0) * rIn, y4 = Math.sin(a0) * rIn;
      ctx.beginPath();
      ctx.moveTo(x1, y1); ctx.lineTo(x2, y2); ctx.lineTo(x3, y3); ctx.lineTo(x4, y4);
      ctx.closePath();
      const bg = ctx.createLinearGradient(x1, y1, x3, y3);
      bg.addColorStop(0, rgbA(mixRgb(iris, lil, 0.25 + shimmer * 0.45), 0.96));
      bg.addColorStop(1, rgbA(mixRgb(vio, [76, 29, 149], 0.35), 0.92));
      ctx.fillStyle = bg;
      ctx.fill();
      ctx.strokeStyle = rgbA(lil, 0.55 + shimmer * 0.35);
      ctx.lineWidth = Math.max(0.65, s * 0.014);
      ctx.lineJoin = 'round';
      ctx.stroke();
    }
    ctx.restore();
    drawSparkle(ctx, cx, cy, s * (0.09 + 0.018 * Math.sin(t * 2.6)), 0.92 * b, lil);
    ctx.restore();
  }

  function drawKimi(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const sky = [56, 189, 248], silver = [241, 245, 249];
    drawHousing(ctx, s, sky, b, '#081222', '#03050a', 0.34);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.45, [
      [0, rgbA(sky, 0.22 * b)],
      [0.6, 'rgba(30,64,175,0.08)'],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const orbA = t * 1.15 - 0.6;
    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(-0.42);
    ctx.strokeStyle = rgbA(sky, 0.38 * b);
    ctx.lineWidth = Math.max(0.75, s * 0.017);
    ctx.beginPath();
    ctx.ellipse(s * 0.04, 0, s * 0.38, s * 0.16, 0, 0, TWO_PI);
    ctx.stroke();
    ctx.strokeStyle = rgbA(sky, 0.84 * b);
    ctx.lineWidth = Math.max(1.1, s * 0.025);
    ctx.lineCap = 'round';
    ctx.beginPath();
    ctx.ellipse(s * 0.04, 0, s * 0.38, s * 0.16, 0, orbA - 0.72, orbA);
    ctx.stroke();
    ctx.restore();

    const mx = cx - s * 0.03, my = cy + s * 0.02, mr = s * 0.255;
    ctx.beginPath();
    ctx.arc(mx, my, mr, 0.55, Math.PI * 1.55);
    ctx.quadraticCurveTo(mx - mr * 0.28, my - mr * 0.05, mx + Math.cos(0.55) * mr, my + Math.sin(0.55) * mr);
    ctx.closePath();
    const cg = ctx.createLinearGradient(mx - mr, my - mr, mx + mr * 0.5, my + mr);
    cg.addColorStop(0, '#ffffff');
    cg.addColorStop(0.55, rgbA(silver, 0.95));
    cg.addColorStop(1, rgbA(sky, 0.78));
    ctx.fillStyle = cg;
    ctx.fill();

    const lx = s * 0.04 + Math.cos(orbA) * s * 0.38;
    const ly = Math.sin(orbA) * s * 0.16;
    const ca = Math.cos(-0.42), sa = Math.sin(-0.42);
    drawSparkle(ctx, cx + lx * ca - ly * sa, cy + lx * sa + ly * ca, Math.max(1.6, s * 0.088), 0.98 * b, sky);
    ctx.restore();
  }

  function drawGLM(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const jade = [16, 185, 129], mint = [110, 231, 183], foam = [236, 253, 245];
    drawHousing(ctx, s, jade, b, '#051a15', '#030807', 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.45, [
      [0, rgbA(jade, 0.25 * b)],
      [0.6, rgbA(mint, 0.08 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    if (s >= 28) {
      ctx.strokeStyle = rgbA(jade, 0.12 * b);
      ctx.lineWidth = 0.6;
      for (let i = 1; i <= 3; i += 1) {
        const p = s * (i * 0.25);
        ctx.beginPath(); ctx.moveTo(p, 0); ctx.lineTo(p, s); ctx.moveTo(0, p); ctx.lineTo(s, p); ctx.stroke();
      }
    }

    const xL = s * 0.20, xR = s * 0.80, yT = s * 0.22, yB = s * 0.78, bh = s * 0.12;
    const dg = ctx.createLinearGradient(xR, yT, xL, yB);
    dg.addColorStop(0, rgbA(foam, 0.95));
    dg.addColorStop(0.5, rgbA(jade, 0.96));
    dg.addColorStop(1, rgbA(mint, 0.90));
    ctx.fillStyle = dg;
    tracePoly(ctx, [[xR - s * 0.17, yT + bh], [xR - s * 0.02, yT + bh], [xL + s * 0.17, yB - bh], [xL + s * 0.02, yB - bh]]);
    ctx.fill();

    const rg = ctx.createLinearGradient(xL, yT, xR, yT);
    rg.addColorStop(0, rgbA(mint, 0.95));
    rg.addColorStop(0.5, rgbA(foam, 0.98));
    rg.addColorStop(1, rgbA(jade, 0.95));
    ctx.fillStyle = rg;
    tracePoly(ctx, [[xL, yT], [xR, yT], [xR - s * 0.06, yT + bh], [xL, yT + bh]]);
    ctx.fill();
    tracePoly(ctx, [[xL + s * 0.06, yB - bh], [xR, yB - bh], [xR, yB], [xL, yB]]);
    ctx.fill();

    const u = ((t * 0.58) % 1 + 1) % 1;
    drawSparkle(ctx, lerp(xR - s * 0.09, xL + s * 0.09, u), lerp(yT + bh * 0.5, yB - bh * 0.5, u),
      Math.max(1.4, s * 0.072), Math.sin(u * Math.PI) * 0.95 * b, foam);
    ctx.restore();
  }

  const MINIMAX_BARS = [
    [0.40, 0.0, -0.02], [0.58, 0.9, -0.06], [0.34, 1.8, 0.06], [0.58, 2.7, -0.06], [0.40, 3.6, -0.02],
  ];
  function drawMiniMax(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const rose = [244, 63, 94], pink = [251, 113, 133], warm = [254, 205, 211];
    drawHousing(ctx, s, rose, b, '#1e0812', '#080307', 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(rose, 0.30 * b)],
      [0.58, rgbA(pink, 0.14 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const bw = Math.max(2.1, s * 0.088);
    const span = s * 0.62;
    const step = (span - bw) / (MINIMAX_BARS.length - 1);
    const x0 = cx - span * 0.5;
    for (let i = 0; i < MINIMAX_BARS.length; i += 1) {
      const bar = MINIMAX_BARS[i];
      const h = s * (bar[0] + 0.065 * Math.sin(t * 2.8 + bar[1]));
      const x = x0 + i * step;
      const y = cy - h * 0.5 + s * bar[2];
      const g = ctx.createLinearGradient(0, y, 0, y + h);
      g.addColorStop(0, rgbA(warm, 0.98));
      g.addColorStop(0.35, rgbA(pink, 0.98));
      g.addColorStop(1, rgbA(i === 2 ? [249, 115, 22] : rose, 0.96));
      rrPath(ctx, x, y, bw, h, bw * 0.48);
      ctx.fillStyle = g;
      ctx.fill();
    }
    ctx.restore();
  }

  const MISTRAL_ROWS = [
    [[255, 216, 0], [0, 6]],
    [[255, 175, 0], [0, 1, 5, 6]],
    [[255, 130, 5], [0, 1, 2, 3, 4, 5, 6]],
    [[250, 80, 15], [0, 3, 6]],
    [[225, 5, 0], [0, 1, 5, 6]],
  ];
  function drawMistral(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    drawHousing(ctx, s, [255, 130, 5], b, '#1b0e04', '#080402', 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA([255, 175, 0], 0.24 * b)],
      [0.6, rgbA([225, 5, 0], 0.12 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const cell = s * 0.088;
    const gap = Math.max(0.4, s * 0.008);
    const totalW = 7 * cell + 6 * gap;
    const totalH = 5 * cell + 4 * gap;
    const ox = cx - totalW * 0.5, oy = cy - totalH * 0.5;
    const wave = (t * 0.9) % 2.4;
    for (let r = 0; r < MISTRAL_ROWS.length; r += 1) {
      const base = MISTRAL_ROWS[r][0];
      const cells = MISTRAL_ROWS[r][1];
      for (let ci = 0; ci < cells.length; ci += 1) {
        const c = cells[ci];
        const boost = Math.max(0, 1 - Math.abs((c / 6) * 1.4 - (wave - 0.5)) * 2.2) * 0.42;
        rrPath(ctx, ox + c * (cell + gap), oy + r * (cell + gap), cell, cell, Math.max(0.6, s * 0.014));
        ctx.fillStyle = rgbA(mixRgb(base, [255, 252, 230], boost), 0.98);
        ctx.fill();
      }
    }
    if (s >= 26) {
      const u = ((t * 0.55) % 1 + 1) % 1;
      ctx.fillStyle = rgbA([255, 216, 0], Math.sin(u * Math.PI) * 0.72 * b);
      ctx.fillRect(lerp(ox + totalW + s * 0.01, s * 0.94, u), oy + 2 * (cell + gap), cell * 0.55, cell * 0.55);
    }
    ctx.restore();
  }

  function drawLlama(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const azure = [0, 130, 251], sky = [56, 189, 248], ice = [224, 242, 254];
    drawHousing(ctx, s, azure, b, '#07142b', '#03060f', 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(azure, 0.28 * b)],
      [0.58, rgbA(sky, 0.12 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const steps = s <= 36 ? 40 : 64;
    const rx = s * 0.34, ry = s * 0.22;
    const ptX = (u) => { const a = u * TWO_PI, sn = Math.sin(a); return cx + (rx * Math.cos(a)) / (1 + 0.65 * sn * sn); };
    const ptY = (u) => { const a = u * TWO_PI, sn = Math.sin(a); return cy + (ry * sn * Math.cos(a) * 1.65) / (1 + 0.65 * sn * sn); };
    const lw = Math.max(2.3, s * 0.095);
    ctx.lineCap = 'round';
    for (let i = 0; i < steps; i += 1) {
      const u0 = i / steps, u1 = (i + 1.15) / steps;
      const shade = 0.5 + 0.5 * Math.cos(u0 * TWO_PI - 0.6);
      ctx.strokeStyle = rgbA(mixRgb(azure, sky, shade * 0.85), 0.96);
      ctx.lineWidth = lw * (0.86 + 0.18 * shade);
      ctx.beginPath();
      ctx.moveTo(ptX(u0), ptY(u0));
      ctx.lineTo(ptX(u1), ptY(u1));
      ctx.stroke();
    }
    const head = ((t * 0.32) % 1 + 1) % 1;
    for (let k = 0; k < 8; k += 1) {
      const u0 = (head - k * 0.016 + 1) % 1;
      const u1 = (head - (k - 1) * 0.016 + 1) % 1;
      ctx.strokeStyle = rgbA(ice, (1 - k / 8) * 0.85);
      ctx.lineWidth = lw * 0.44 * (1 - k / 12);
      ctx.beginPath();
      ctx.moveTo(ptX(u0), ptY(u0));
      ctx.lineTo(ptX(u1), ptY(u1));
      ctx.stroke();
    }
    drawSparkle(ctx, ptX(head), ptY(head), Math.max(1.3, s * 0.056), 0.88 * b, ice);
    ctx.restore();
  }

  function drawGemma(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const sky = [96, 165, 250], aqua = [103, 232, 249], lav = [192, 132, 252], white = [248, 250, 252];
    drawHousing(ctx, s, sky, b, '#0b152b', '#04060d', 0.34);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(aqua, 0.25 * b)],
      [0.52, rgbA(lav, 0.14 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const R = s * 0.36;
    const crownY = cy - R * 0.36, topY = cy - R * 0.82, botY = cy + R * 0.96;
    const tL = [cx - R * 0.48, topY], tR = [cx + R * 0.48, topY];
    const gL = [cx - R * 0.88, crownY], gML = [cx - R * 0.34, crownY], gMR = [cx + R * 0.34, crownY], gR = [cx + R * 0.88, crownY];
    const bot = [cx, botY];
    const facets = [
      [[tL, tR, gMR, gML], white],
      [[tL, gML, gL], aqua],
      [[tR, gR, gMR], lav],
      [[gL, gML, bot], sky],
      [[gML, gMR, bot], [100, 198, 250]],
      [[gMR, gR, bot], [129, 140, 248]],
    ];
    ctx.lineJoin = 'round';
    for (let i = 0; i < facets.length; i += 1) {
      const sh = 0.5 + 0.5 * Math.sin(t * 2.1 + i * 1.15);
      tracePoly(ctx, facets[i][0]);
      ctx.fillStyle = rgbA(mixRgb(facets[i][1], white, sh * 0.34), 0.95);
      ctx.fill();
      ctx.strokeStyle = rgbA(white, 0.62);
      ctx.lineWidth = Math.max(0.65, s * 0.015);
      ctx.stroke();
    }
    drawSparkle(ctx, cx - R * 0.28, topY + R * 0.16, Math.max(1.5, s * 0.072), (0.65 + 0.3 * Math.sin(t * 2.7)) * b, white);
    ctx.restore();
  }

  function drawGptOss(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const mint = [45, 212, 191], silver = [203, 213, 225], white = [248, 250, 252];
    drawHousing(ctx, s, mint, b, '#08171a', '#03060a', 0.34);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.44, [
      [0, rgbA(mint, 0.26 * b)],
      [0.58, rgbA(silver, 0.08 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const R = s * 0.33;
    ctx.strokeStyle = rgbA(silver, 0.72 * b);
    ctx.lineWidth = Math.max(0.95, s * 0.022);
    ctx.beginPath(); ctx.arc(cx, cy, R, 0, TWO_PI); ctx.stroke();

    const rings = [
      [R, R * 0.34, -0.35 + Math.sin(t * 0.4) * 0.08, silver, 0.78],
      [R * 0.38, R, 0.22 + t * 0.25, mint, 0.65],
      [R * 0.72, R * 0.28, 0.78 - t * 0.18, silver, 0.48],
    ];
    for (let i = 0; i < rings.length; i += 1) {
      const rg = rings[i];
      ctx.save();
      ctx.translate(cx, cy);
      ctx.rotate(rg[2]);
      ctx.strokeStyle = rgbA(rg[3], rg[4] * b);
      ctx.lineWidth = Math.max(0.75, s * 0.017);
      ctx.beginPath(); ctx.ellipse(0, 0, rg[0], rg[1], 0, 0, TWO_PI); ctx.stroke();
      ctx.restore();
    }

    const cr = s * (0.095 + 0.012 * Math.sin(t * 2.5));
    fillHalo(ctx, cx, cy, cr * 2.6, [
      [0, rgbA(white, 0.95)],
      [0.4, rgbA(mint, 0.72)],
      [1, rgbA(mint, 0)],
    ]);
    ctx.fillStyle = rgbA(white, 0.96);
    ctx.beginPath(); ctx.arc(cx, cy, cr * 0.62, 0, TWO_PI); ctx.fill();
    ctx.restore();
  }

  function drawNemotron(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const nv = [118, 185, 0], lime = [163, 230, 53], glow = [236, 252, 203];
    drawHousing(ctx, s, nv, b, '#0f1c05', '#040802', 0.36);
    ctx.save();
    clipHousing(ctx, s);

    fillHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(nv, 0.30 * b)],
      [0.6, rgbA(lime, 0.10 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    const rx = s * 0.36, ry = s * 0.25;
    ctx.beginPath();
    ctx.moveTo(cx - rx, cy);
    ctx.quadraticCurveTo(cx, cy - ry * 1.45, cx + rx, cy);
    ctx.quadraticCurveTo(cx, cy + ry * 1.45, cx - rx, cy);
    ctx.closePath();
    ctx.strokeStyle = rgbA(nv, 0.92);
    ctx.lineWidth = Math.max(1.4, s * 0.036);
    ctx.stroke();

    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(t * 0.65);
    ctx.strokeStyle = rgbA(lime, 0.95);
    ctx.lineWidth = Math.max(1.1, s * 0.028);
    ctx.lineCap = 'round';
    ctx.beginPath();
    for (let i = 0; i <= 36; i += 1) {
      const u = i / 36;
      const a = u * Math.PI * 2.55;
      const r = s * (0.04 + u * 0.19);
      const x = Math.cos(a) * r, y = Math.sin(a) * r;
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }
    ctx.stroke();
    ctx.fillStyle = rgbA(glow, 0.98);
    ctx.beginPath(); ctx.arc(0, 0, Math.max(1.4, s * 0.05), 0, TWO_PI); ctx.fill();
    ctx.restore();
    ctx.restore();
  }

  function drawNeutral3P(ctx, s, t, b) {
    const cx = s * 0.5, cy = s * 0.5;
    const slate = [148, 163, 184], hi = [226, 232, 240];
    drawHousing(ctx, s, slate, b, '#111520', '#05070c', 0.30);
    ctx.save();
    clipHousing(ctx, s);
    const R = s * 0.32;
    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(t * 0.18);
    ctx.beginPath();
    for (let i = 0; i < 6; i += 1) {
      const a = (i / 6) * TWO_PI - Math.PI / 2;
      const x = Math.cos(a) * R, y = Math.sin(a) * R;
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }
    ctx.closePath();
    ctx.strokeStyle = rgbA(slate, 0.82 * b);
    ctx.lineWidth = Math.max(1.1, s * 0.028);
    ctx.stroke();
    ctx.restore();

    const r2 = s * 0.17;
    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(-t * 0.35);
    ctx.beginPath();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI / 2;
      const x = Math.cos(a) * r2, y = Math.sin(a) * r2;
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }
    ctx.closePath();
    ctx.strokeStyle = rgbA(hi, 0.90 * b);
    ctx.lineWidth = Math.max(0.95, s * 0.022);
    ctx.stroke();
    ctx.restore();

    ctx.fillStyle = rgbA(hi, 0.95);
    ctx.beginPath(); ctx.arc(cx, cy, Math.max(1.3, s * 0.045), 0, TWO_PI); ctx.fill();
    ctx.restore();
  }

  function draw(ctx, s, key, t, _isLight, bright) {
    if (!hasFullCtx(ctx)) return false;
    const k = String(key || '').toLowerCase();
    const b = clamp(Number(bright) > 0 ? Number(bright) : 1, 0.2, 2.0);
    const tm = Number.isFinite(t) ? t : 0;
    if (k === 'grok') { drawGrok(ctx, s, tm, b, 'flagship'); return true; }
    if (k === 'grok-heavy') { drawGrok(ctx, s, tm, b, 'heavy'); return true; }
    if (k === 'grok-fast') { drawGrok(ctx, s, tm, b, 'fast'); return true; }
    if (k === 'composer') { drawComposer(ctx, s, tm, b, false); return true; }
    if (k === 'composer-fast') { drawComposer(ctx, s, tm, b, true); return true; }
    if (k === 'deepseek') { drawDeepSeek(ctx, s, tm, b, false); return true; }
    if (k === 'deepseek-fast') { drawDeepSeek(ctx, s, tm, b, true); return true; }
    if (k === 'qwen') { drawQwen(ctx, s, tm, b); return true; }
    if (k === 'kimi') { drawKimi(ctx, s, tm, b); return true; }
    if (k === 'glm') { drawGLM(ctx, s, tm, b); return true; }
    if (k === 'minimax') { drawMiniMax(ctx, s, tm, b); return true; }
    if (k === 'mistral') { drawMistral(ctx, s, tm, b); return true; }
    if (k === 'llama') { drawLlama(ctx, s, tm, b); return true; }
    if (k === 'gemma') { drawGemma(ctx, s, tm, b); return true; }
    if (k === 'gpt-oss') { drawGptOss(ctx, s, tm, b); return true; }
    if (k === 'nemotron') { drawNemotron(ctx, s, tm, b); return true; }
    if (k === '3p') { drawNeutral3P(ctx, s, tm, b); return true; }
    return false;
  }

  /* ==================== PROVIDER CHITS (CANVAS + SVG) ==================== */

  const QWEN_BLADES = [
    [[12, 2.2], [15.2, 4.1], [15.2, 10.0], [12, 8.1]],
    [[20.5, 7.1], [20.5, 10.8], [15.4, 13.8], [15.4, 10.0]],
    [[20.5, 16.9], [17.3, 18.8], [12.2, 15.8], [15.4, 14.0]],
    [[12, 21.8], [8.8, 19.9], [8.8, 14.0], [12, 15.9]],
    [[3.5, 16.9], [3.5, 13.2], [8.6, 10.2], [8.6, 14.0]],
    [[3.5, 7.1], [6.7, 5.2], [11.8, 8.2], [8.6, 10.0]],
  ];
  const MISTRAL_CHIT_RECTS = [
    ['#ffd800', 3.5, 4.5, 3.4, 3], ['#ffd800', 17.1, 4.5, 3.4, 3],
    ['#ffaf00', 3.5, 7.5, 6.8, 3], ['#ffaf00', 13.7, 7.5, 6.8, 3],
    ['#ff8205', 3.5, 10.5, 17.0, 3],
    ['#fa500f', 3.5, 13.5, 3.4, 3], ['#fa500f', 10.3, 13.5, 3.4, 3], ['#fa500f', 17.1, 13.5, 3.4, 3],
    ['#e10500', 2.5, 16.5, 5.4, 3], ['#e10500', 16.1, 16.5, 5.4, 3],
  ];
  const MINIMAX_CHIT_PILLS = [
    ['#f43f5e', 3.1, 6.4, 2.7, 11.6],
    ['#fb7185', 6.9, 4.2, 2.7, 15.0],
    ['#fda4af', 10.7, 8.6, 2.7, 10.0],
    ['#fb7185', 14.5, 4.2, 2.7, 15.0],
    ['#f43f5e', 18.3, 6.4, 2.7, 11.6],
  ];

  function drawChitCanvas(ctx, ox, oy, sc, provider) {
    if (!ctx || !hasChit(provider) || typeof ctx.translate !== 'function' || typeof ctx.scale !== 'function') return false;
    provider = String(provider).toLowerCase();
    const hasCubic = typeof ctx.bezierCurveTo === 'function';
    ctx.save();
    ctx.translate(ox, oy);
    ctx.scale(sc, sc);
    if (provider === 'xai') {
      ctx.fillStyle = '#f8fafc';
      tracePoly(ctx, [[16.9, 2.6], [20.8, 2.6], [7.1, 21.4], [3.2, 21.4]]); ctx.fill();
      tracePoly(ctx, [[3.2, 7.6], [7.1, 7.6], [9.9, 11.5], [8.0, 14.1]]); ctx.fill();
      tracePoly(ctx, [[12.2, 16.5], [14.1, 13.9], [19.6, 21.4], [15.6, 21.4]]); ctx.fill();
    } else if (provider === 'deepseek') {
      ctx.fillStyle = '#4d6bfe';
      if (hasCubic) {
        traceWhale(ctx);
      } else {
        ctx.beginPath(); ctx.arc(12, 12.6, 6.8, 0, TWO_PI);
      }
      ctx.fill();
      ctx.fillStyle = '#e0f2fe';
      ctx.beginPath(); ctx.arc(15.5, 10.9, 1.3, 0, TWO_PI); ctx.fill();
      if (hasCubic) {
        ctx.strokeStyle = '#93c5fd'; ctx.lineWidth = 1.4; ctx.lineCap = 'round';
        ctx.beginPath(); ctx.moveTo(11.6, 15.6); ctx.bezierCurveTo(13.9, 16.0, 15.9, 15.2, 17.2, 13.8); ctx.stroke();
      }
    } else if (provider === 'qwen') {
      ctx.fillStyle = '#8b7dff';
      for (let i = 0; i < QWEN_BLADES.length; i += 1) { tracePoly(ctx, QWEN_BLADES[i]); ctx.fill(); }
    } else if (provider === 'kimi') {
      ctx.strokeStyle = '#f8fafc'; ctx.lineWidth = 2.9; ctx.lineCap = 'round'; ctx.lineJoin = 'round';
      ctx.beginPath();
      ctx.moveTo(6.0, 4.6); ctx.lineTo(6.0, 19.4);
      ctx.moveTo(13.8, 8.6); ctx.lineTo(8.6, 12.8); ctx.lineTo(16.6, 19.4);
      ctx.stroke();
      ctx.fillStyle = '#38bdf8';
      ctx.beginPath(); ctx.arc(17.2, 6.2, 2.2, 0, TWO_PI); ctx.fill();
    } else if (provider === 'glm') {
      ctx.fillStyle = '#6ee7b7';
      tracePoly(ctx, [[4.0, 4.6], [19.6, 4.6], [17.8, 8.0], [4.0, 8.0]]); ctx.fill();
      tracePoly(ctx, [[4.4, 16.0], [20.0, 16.0], [20.0, 19.4], [6.2, 19.4]]); ctx.fill();
      ctx.fillStyle = '#10b981';
      tracePoly(ctx, [[15.0, 8.0], [19.2, 8.0], [9.0, 16.0], [4.8, 16.0]]); ctx.fill();
    } else if (provider === 'minimax') {
      for (let i = 0; i < MINIMAX_CHIT_PILLS.length; i += 1) {
        const p = MINIMAX_CHIT_PILLS[i];
        ctx.fillStyle = p[0];
        if (typeof ctx.roundRect === 'function' || typeof ctx.arcTo === 'function') {
          rrPath(ctx, p[1], p[2], p[3], p[4], 1.35); ctx.fill();
        } else {
          ctx.fillRect(p[1], p[2], p[3], p[4]);
        }
      }
    } else if (provider === 'mistral') {
      for (let i = 0; i < MISTRAL_CHIT_RECTS.length; i += 1) {
        const r = MISTRAL_CHIT_RECTS[i];
        ctx.fillStyle = r[0]; ctx.fillRect(r[1], r[2], r[3], r[4]);
      }
    } else if (provider === 'meta') {
      ctx.lineWidth = 2.7; ctx.lineCap = 'round'; ctx.lineJoin = 'round';
      ctx.strokeStyle = '#38bdf8';
      ctx.beginPath();
      if (hasCubic) {
        ctx.moveTo(12, 11.6);
        ctx.bezierCurveTo(10.0, 7.8, 7.8, 6.2, 5.9, 6.2);
        ctx.bezierCurveTo(3.7, 6.2, 2.4, 8.6, 2.4, 11.9);
        ctx.bezierCurveTo(2.4, 15.3, 3.9, 17.8, 6.1, 17.8);
        ctx.bezierCurveTo(8.1, 17.8, 9.8, 15.9, 12, 12.2);
        ctx.bezierCurveTo(14.2, 8.5, 15.9, 6.2, 17.9, 6.2);
        ctx.bezierCurveTo(20.1, 6.2, 21.6, 8.7, 21.6, 12.1);
        ctx.bezierCurveTo(21.6, 15.4, 20.3, 17.8, 18.1, 17.8);
        ctx.bezierCurveTo(16.2, 17.8, 14.0, 16.2, 12, 12.4);
      } else {
        ctx.arc(7.2, 12, 4.4, 0, TWO_PI);
        ctx.moveTo(21.2, 12); ctx.arc(16.8, 12, 4.4, 0, TWO_PI);
      }
      ctx.stroke();
      if (hasCubic) {
        ctx.strokeStyle = '#0082fb';
        ctx.beginPath();
        ctx.moveTo(12, 12.2);
        ctx.bezierCurveTo(14.2, 8.5, 15.9, 6.2, 17.9, 6.2);
        ctx.bezierCurveTo(20.1, 6.2, 21.6, 8.7, 21.6, 12.1);
        ctx.bezierCurveTo(21.6, 15.4, 20.3, 17.8, 18.1, 17.8);
        ctx.stroke();
      }
    } else if (provider === 'nvidia') {
      ctx.strokeStyle = '#76b900'; ctx.lineWidth = 2.4; ctx.lineJoin = 'round';
      ctx.beginPath();
      if (hasCubic) {
        ctx.moveTo(3.2, 12.0);
        ctx.bezierCurveTo(5.6, 7.0, 10.6, 4.8, 15.8, 6.0);
        ctx.bezierCurveTo(18.5, 6.6, 20.5, 8.6, 21.2, 11.4);
        ctx.bezierCurveTo(19.0, 15.8, 14.2, 18.4, 9.0, 17.2);
        ctx.bezierCurveTo(6.2, 16.5, 4.2, 14.6, 3.2, 12.0);
        ctx.closePath();
      } else {
        ctx.arc(12, 12, 6.2, 0, TWO_PI);
      }
      ctx.stroke();
      if (hasCubic) {
        ctx.strokeStyle = '#a3e635'; ctx.lineWidth = 2.0; ctx.lineCap = 'round';
        ctx.beginPath();
        ctx.moveTo(7.6, 12.1);
        ctx.bezierCurveTo(9.2, 9.4, 12.6, 8.4, 15.4, 9.8);
        ctx.bezierCurveTo(14.0, 13.0, 10.8, 14.2, 8.2, 12.8);
        ctx.stroke();
      }
      ctx.fillStyle = '#d9f99d';
      ctx.beginPath(); ctx.arc(11.8, 11.6, 1.5, 0, TWO_PI); ctx.fill();
    } else if (provider === 'local') {
      ctx.strokeStyle = '#94a3b8'; ctx.lineWidth = 2.2; ctx.lineJoin = 'round';
      tracePoly(ctx, [[12, 3.4], [19.6, 7.8], [19.6, 16.2], [12, 20.6], [4.4, 16.2], [4.4, 7.8]]);
      ctx.stroke();
      ctx.fillStyle = '#cbd5e1';
      ctx.beginPath(); ctx.arc(12, 12, 2.7, 0, TWO_PI); ctx.fill();
    }
    ctx.restore();
    return true;
  }

  const WHALE_D = 'M20.2,11.7 C20.2,16.5 16.2,19.2 11.4,19.2 C7.4,19.2 4.6,16.8 4.4,13.6 C2.8,13.2 2.0,11.7 2.4,10.2 C3.4,10.9 4.5,10.9 5.3,10.4 C5.0,9.0 5.9,7.6 7.2,7.1 C7.1,8.3 7.7,9.1 8.6,9.5 C10.0,7.1 12.8,5.9 15.7,6.3 C18.5,6.8 20.2,8.9 20.2,11.7 Z';
  const WHALE_TILE_D = 'M19.0,11.8 C19.0,15.8 15.7,18.2 11.4,18.2 C7.8,18.2 5.4,16.0 5.2,13.3 C3.9,12.9 3.2,11.6 3.5,10.2 C4.4,10.9 5.3,10.9 6.1,10.4 C5.8,9.1 6.6,7.9 7.8,7.4 C7.7,8.5 8.2,9.3 9.0,9.7 C10.2,7.6 12.6,6.6 15.1,7.0 C17.5,7.4 19.0,9.3 19.0,11.8 Z';

  function chitSvgSpecs(provider) {
    provider = String(provider || '').toLowerCase();
    if (provider === 'xai') {
      return [
        ['polygon', { points: '16.9,2.6 20.8,2.6 7.1,21.4 3.2,21.4', fill: '#f8fafc' }],
        ['polygon', { points: '3.2,7.6 7.1,7.6 9.9,11.5 8.0,14.1', fill: '#f8fafc' }],
        ['polygon', { points: '12.2,16.5 14.1,13.9 19.6,21.4 15.6,21.4', fill: '#f8fafc' }],
      ];
    }
    if (provider === 'deepseek') {
      return [
        ['path', { d: WHALE_D, fill: '#4d6bfe' }],
        ['circle', { cx: 15.5, cy: 10.9, r: 1.25, fill: '#e0f2fe' }],
        ['path', { d: 'M11.6,15.6 C13.9,16.0 15.9,15.2 17.2,13.8', fill: 'none', stroke: '#93c5fd', 'stroke-width': '1.35', 'stroke-linecap': 'round' }],
      ];
    }
    if (provider === 'qwen') {
      return [
        ['path', { d: 'M12,2.2 L15.2,4.1 L15.2,10.0 L12,8.1 Z M20.5,7.1 L20.5,10.8 L15.4,13.8 L15.4,10.0 Z M20.5,16.9 L17.3,18.8 L12.2,15.8 L15.4,14.0 Z M12,21.8 L8.8,19.9 L8.8,14.0 L12,15.9 Z M3.5,16.9 L3.5,13.2 L8.6,10.2 L8.6,14.0 Z M3.5,7.1 L6.7,5.2 L11.8,8.2 L8.6,10.0 Z', fill: '#8b7dff' }],
      ];
    }
    if (provider === 'kimi') {
      return [
        ['path', { d: 'M6.0,4.6 V19.4 M13.8,8.6 L8.6,12.8 L16.6,19.4', fill: 'none', stroke: '#f8fafc', 'stroke-width': '2.9', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }],
        ['circle', { cx: 17.2, cy: 6.2, r: 2.15, fill: '#38bdf8' }],
      ];
    }
    if (provider === 'glm') {
      return [
        ['polygon', { points: '4.0,4.6 19.6,4.6 17.8,8.0 4.0,8.0', fill: '#6ee7b7' }],
        ['polygon', { points: '15.0,8.0 19.2,8.0 9.0,16.0 4.8,16.0', fill: '#10b981' }],
        ['polygon', { points: '4.4,16.0 20.0,16.0 20.0,19.4 6.2,19.4', fill: '#6ee7b7' }],
      ];
    }
    if (provider === 'minimax') {
      return MINIMAX_CHIT_PILLS.map((p) => ['rect', { x: p[1], y: p[2], width: p[3], height: p[4], rx: 1.35, fill: p[0] }]);
    }
    if (provider === 'mistral') {
      return MISTRAL_CHIT_RECTS.map((r) => ['rect', { x: r[1], y: r[2], width: r[3], height: r[4], fill: r[0] }]);
    }
    if (provider === 'meta') {
      return [
        ['path', { d: 'M12,11.6 C10.0,7.8 7.8,6.2 5.9,6.2 C3.7,6.2 2.4,8.6 2.4,11.9 C2.4,15.3 3.9,17.8 6.1,17.8 C8.1,17.8 9.8,15.9 12,12.2 C14.2,8.5 15.9,6.2 17.9,6.2 C20.1,6.2 21.6,8.7 21.6,12.1 C21.6,15.4 20.3,17.8 18.1,17.8 C16.2,17.8 14.0,16.2 12,12.4', fill: 'none', stroke: '#38bdf8', 'stroke-width': '2.65', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }],
        ['path', { d: 'M12,12.2 C14.2,8.5 15.9,6.2 17.9,6.2 C20.1,6.2 21.6,8.7 21.6,12.1 C21.6,15.4 20.3,17.8 18.1,17.8', fill: 'none', stroke: '#0082fb', 'stroke-width': '2.65', 'stroke-linecap': 'round' }],
      ];
    }
    if (provider === 'nvidia') {
      return [
        ['path', { d: 'M3.2,12.0 C5.6,7.0 10.6,4.8 15.8,6.0 C18.5,6.6 20.5,8.6 21.2,11.4 C19.0,15.8 14.2,18.4 9.0,17.2 C6.2,16.5 4.2,14.6 3.2,12.0 Z', fill: 'none', stroke: '#76b900', 'stroke-width': '2.3', 'stroke-linejoin': 'round' }],
        ['path', { d: 'M7.6,12.1 C9.2,9.4 12.6,8.4 15.4,9.8 C14.0,13.0 10.8,14.2 8.2,12.8', fill: 'none', stroke: '#a3e635', 'stroke-width': '2.0', 'stroke-linecap': 'round' }],
        ['circle', { cx: 11.8, cy: 11.6, r: 1.4, fill: '#d9f99d' }],
      ];
    }
    if (provider === 'local') {
      return [
        ['polygon', { points: '12,3.4 19.6,7.8 19.6,16.2 12,20.6 4.4,16.2 4.4,7.8', fill: 'none', stroke: '#94a3b8', 'stroke-width': '2.2', 'stroke-linejoin': 'round' }],
        ['circle', { cx: 12, cy: 12, r: 2.7, fill: '#cbd5e1' }],
      ];
    }
    return [];
  }

  /* ==================== STATIC TILE / FALLBACK SVG SPECS ==================== */

  function glyphSpecsForKey(key, ink, accent, core, darkBg) {
    if (key === 'grok') {
      return [
        ['path', { d: 'M16.9,7.4 A6.5,6.5 0 1,0 18.2,14.2', fill: 'none', stroke: ink, 'stroke-width': '2.2', 'stroke-linecap': 'round' }],
        ['path', { d: 'M4.8,18.6 Q11.8,13.2 19.8,4.2 Q15.0,13.8 7.4,19.4 Z', fill: core }],
      ];
    }
    if (key === 'grok-heavy') {
      return [
        ['ellipse', { cx: 12, cy: 12, rx: 8.8, ry: 3.3, transform: 'rotate(-38 12 12)', fill: 'none', stroke: accent, 'stroke-width': '1.0', opacity: '0.68' }],
        ['path', { d: 'M16.5,7.8 A6.0,6.0 0 1,0 17.7,14.0', fill: 'none', stroke: ink, 'stroke-width': '2.1', 'stroke-linecap': 'round' }],
        ['path', { d: 'M5.2,18.2 Q11.8,13.2 19.4,4.6 Q14.8,13.6 7.6,19.0 Z', fill: core }],
      ];
    }
    if (key === 'grok-fast') {
      return [
        ['path', { d: 'M16.0,8.2 A5.2,5.2 0 1,0 17.0,13.6', fill: 'none', stroke: ink, 'stroke-width': '1.7', 'stroke-linecap': 'round' }],
        ['path', { d: 'M4.0,19.2 Q11.8,13.0 20.4,3.6 Q14.8,13.4 6.6,19.8 Z', fill: core }],
      ];
    }
    if (key === 'composer') {
      return [
        ['polygon', { points: '12,3.4 19.4,7.7 12,12 4.6,7.7', fill: ink, opacity: '0.92' }],
        ['polygon', { points: '4.6,7.7 12,12 12,20.6 4.6,16.3', fill: accent, 'fill-opacity': '0.22', stroke: ink, 'stroke-width': '0.95', 'stroke-linejoin': 'round' }],
        ['polygon', { points: '19.4,7.7 12,12 12,20.6 19.4,16.3', fill: accent, 'fill-opacity': '0.48', stroke: ink, 'stroke-width': '0.95', 'stroke-linejoin': 'round' }],
        ['polygon', { points: '12,9.8 13.8,11.6 12,13.8 10.2,11.6', fill: core }],
      ];
    }
    if (key === 'composer-fast') {
      return [
        ['polygon', { points: '12,4.6 18.4,8.3 12,12 5.6,8.3', fill: ink, opacity: '0.92' }],
        ['polygon', { points: '5.6,8.3 12,12 12,19.4 5.6,15.7', fill: 'none', stroke: ink, 'stroke-width': '0.95', 'stroke-linejoin': 'round' }],
        ['polygon', { points: '18.4,8.3 12,12 12,19.4 18.4,15.7', fill: accent, 'fill-opacity': '0.42', stroke: ink, 'stroke-width': '0.95', 'stroke-linejoin': 'round' }],
      ];
    }
    if (key === 'deepseek') {
      return [
        ['circle', { cx: 12.6, cy: 12, r: 8.0, fill: 'none', stroke: accent, 'stroke-width': '0.8', opacity: '0.44' }],
        ['path', { d: WHALE_TILE_D, fill: ink }],
        ['circle', { cx: 15.1, cy: 11.1, r: 1.05, fill: darkBg }],
      ];
    }
    if (key === 'deepseek-fast') {
      return [
        ['path', { d: 'M18.4,11.8 C18.4,15.2 15.5,17.4 11.6,17.4 C8.4,17.4 6.2,15.6 6.0,13.1 C4.9,12.8 4.4,11.7 4.6,10.6 C5.4,11.2 6.2,11.1 6.8,10.7 C6.6,9.6 7.3,8.5 8.3,8.1 C8.2,9.0 8.7,9.7 9.4,10.0 C10.5,8.2 12.6,7.3 14.8,7.7 C17.0,8.0 18.4,9.6 18.4,11.8 Z', fill: 'none', stroke: ink, 'stroke-width': '1.35', 'stroke-linejoin': 'round' }],
        ['circle', { cx: 14.8, cy: 11.2, r: 1.0, fill: ink }],
      ];
    }
    if (key === 'qwen') {
      return [
        ['path', { d: 'M12,3.4 L14.8,5.0 L14.8,10.2 L12,8.6 Z M19.4,7.7 L19.4,10.9 L15.0,13.5 L15.0,10.2 Z M19.4,16.3 L16.6,17.9 L12.2,15.3 L15.0,13.7 Z M12,20.6 L9.2,19.0 L9.2,13.8 L12,15.4 Z M4.6,16.3 L4.6,13.1 L9.0,10.5 L9.0,13.8 Z M4.6,7.7 L7.4,6.1 L11.8,8.7 L9.0,10.3 Z', fill: ink, opacity: '0.92' }],
        ['circle', { cx: 12, cy: 12, r: 1.5, fill: core }],
      ];
    }
    if (key === 'kimi') {
      return [
        ['ellipse', { cx: 12.8, cy: 12, rx: 8.4, ry: 3.4, transform: 'rotate(-24 12 12)', fill: 'none', stroke: accent, 'stroke-width': '0.95', opacity: '0.72' }],
        ['path', { d: 'M11.6,6.2 A6.0,6.0 0 1,0 11.6,17.8 A4.2,6.0 0 1,1 11.6,6.2 Z', fill: ink }],
        ['circle', { cx: 18.6, cy: 8.2, r: 1.65, fill: '#38bdf8' }],
      ];
    }
    if (key === 'glm') {
      return [
        ['polygon', { points: '4.8,5.2 19.2,5.2 17.6,8.0 4.8,8.0', fill: ink }],
        ['polygon', { points: '15.0,8.0 18.8,8.0 9.0,16.0 5.2,16.0', fill: accent }],
        ['polygon', { points: '5.2,16.0 19.2,16.0 19.2,18.8 6.4,18.8', fill: ink }],
      ];
    }
    if (key === 'minimax') {
      return [
        ['rect', { x: 4.5, y: 7.2, width: 2.2, height: 9.8, rx: 1.1, fill: '#f43f5e' }],
        ['rect', { x: 7.7, y: 5.2, width: 2.2, height: 12.8, rx: 1.1, fill: '#fb7185' }],
        ['rect', { x: 10.9, y: 8.8, width: 2.2, height: 8.6, rx: 1.1, fill: '#fda4af' }],
        ['rect', { x: 14.1, y: 5.2, width: 2.2, height: 12.8, rx: 1.1, fill: '#fb7185' }],
        ['rect', { x: 17.3, y: 7.2, width: 2.2, height: 9.8, rx: 1.1, fill: '#f43f5e' }],
      ];
    }
    if (key === 'mistral') {
      return [
        ['rect', { x: 4.5, y: 5.5, width: 3.0, height: 2.6, fill: '#ffd800' }],
        ['rect', { x: 16.5, y: 5.5, width: 3.0, height: 2.6, fill: '#ffd800' }],
        ['rect', { x: 4.5, y: 8.1, width: 6.0, height: 2.6, fill: '#ffaf00' }],
        ['rect', { x: 13.5, y: 8.1, width: 6.0, height: 2.6, fill: '#ffaf00' }],
        ['rect', { x: 4.5, y: 10.7, width: 15.0, height: 2.6, fill: '#ff8205' }],
        ['rect', { x: 4.5, y: 13.3, width: 3.0, height: 2.6, fill: '#fa500f' }],
        ['rect', { x: 10.5, y: 13.3, width: 3.0, height: 2.6, fill: '#fa500f' }],
        ['rect', { x: 16.5, y: 13.3, width: 3.0, height: 2.6, fill: '#fa500f' }],
        ['rect', { x: 3.5, y: 15.9, width: 5.0, height: 2.6, fill: '#e10500' }],
        ['rect', { x: 15.5, y: 15.9, width: 5.0, height: 2.6, fill: '#e10500' }],
      ];
    }
    if (key === 'llama') {
      return [
        ['path', { d: 'M12,11.6 C10.2,8.2 8.2,6.8 6.4,6.8 C4.4,6.8 3.2,9.0 3.2,12.0 C3.2,15.0 4.6,17.2 6.6,17.2 C8.4,17.2 10.0,15.5 12,12.2 C14.0,8.9 15.6,6.8 17.4,6.8 C19.4,6.8 20.8,9.0 20.8,12.0 C20.8,15.0 19.6,17.2 17.6,17.2 C15.8,17.2 13.8,15.8 12,12.4', fill: 'none', stroke: ink, 'stroke-width': '2.15', 'stroke-linecap': 'round' }],
      ];
    }
    if (key === 'gemma') {
      return [
        ['polygon', { points: '7.8,5.4 16.2,5.4 19.6,9.4 12,19.4 4.4,9.4', fill: '#60a5fa', opacity: '0.28' }],
        ['polygon', { points: '7.8,5.4 16.2,5.4 14.6,9.4 9.4,9.4', fill: '#e0f2fe', opacity: '0.82' }],
        ['polygon', { points: '7.8,5.4 9.4,9.4 4.4,9.4', fill: '#67e8f9', opacity: '0.72' }],
        ['polygon', { points: '16.2,5.4 19.6,9.4 14.6,9.4', fill: '#c084fc', opacity: '0.72' }],
        ['polygon', { points: '9.4,9.4 14.6,9.4 12,19.4', fill: '#38bdf8', opacity: '0.62' }],
        ['polygon', { points: '7.8,5.4 16.2,5.4 19.6,9.4 12,19.4 4.4,9.4', fill: 'none', stroke: ink, 'stroke-width': '0.95', 'stroke-linejoin': 'round' }],
      ];
    }
    if (key === 'gpt-oss') {
      return [
        ['circle', { cx: 12, cy: 12, r: 7.6, fill: 'none', stroke: ink, 'stroke-width': '1.1' }],
        ['ellipse', { cx: 12, cy: 12, rx: 7.6, ry: 2.7, transform: 'rotate(-20 12 12)', fill: 'none', stroke: ink, 'stroke-width': '0.9', opacity: '0.8' }],
        ['ellipse', { cx: 12, cy: 12, rx: 2.9, ry: 7.6, transform: 'rotate(14 12 12)', fill: 'none', stroke: accent, 'stroke-width': '0.9', opacity: '0.78' }],
        ['circle', { cx: 12, cy: 12, r: 2.0, fill: accent }],
      ];
    }
    if (key === 'nemotron') {
      return [
        ['path', { d: 'M4.0,12.0 C6.2,7.4 10.6,5.4 15.4,6.5 C17.8,7.1 19.5,9.0 20.0,11.5 C18.0,15.5 13.8,17.8 9.2,16.7 C6.8,16.1 4.9,14.3 4.0,12.0 Z', fill: 'none', stroke: accent, 'stroke-width': '1.6', 'stroke-linejoin': 'round' }],
        ['path', { d: 'M8.0,12.1 C9.4,9.8 12.4,9.0 14.8,10.2 C13.6,12.8 10.8,13.9 8.6,12.7', fill: 'none', stroke: ink, 'stroke-width': '1.45', 'stroke-linecap': 'round' }],
        ['circle', { cx: 11.8, cy: 11.6, r: 1.2, fill: '#ecfccb' }],
      ];
    }
    if (key === '3p') {
      return [
        ['polygon', { points: '12,4.4 18.6,8.2 18.6,15.8 12,19.6 5.4,15.8 5.4,8.2', fill: 'none', stroke: accent, 'stroke-width': '1.3', 'stroke-linejoin': 'round' }],
        ['polygon', { points: '12,8.0 15.5,14.0 8.5,14.0', fill: 'none', stroke: ink, 'stroke-width': '1.05', 'stroke-linejoin': 'round' }],
        ['circle', { cx: 12, cy: 12, r: 1.2, fill: ink }],
      ];
    }
    return [];
  }

  function tileSvgSpecs(key, _pfx, _isPhys) {
    return glyphSpecsForKey(
      String(key || '').toLowerCase(),
      'var(--model-ink, #f2f2fc)',
      'var(--model-accent, #94a3b8)',
      '#ffffff',
      '#090c14'
    );
  }

  function staticHtmlSpecs(key, spec) {
    const k = String(key || '').toLowerCase();
    const c1 = spec?.c1 ? rgbA(spec.c1, 0.92) : '#94a3b8';
    const c2 = spec?.c2 ? rgbA(spec.c2, 0.92) : '#e2e8f0';
    const rim = spec?.c1 ? rgbA(spec.c1, 0.36) : 'rgba(148,163,184,0.34)';
    const core = spec?.coreHex || '#ffffff';
    const ink = (k === 'grok' || k === 'grok-fast' || k === 'grok-heavy' || k === 'composer' || k === 'composer-fast' || k === 'kimi' || k === 'gpt-oss' || k === '3p')
      ? '#e2e8f0' : c2;
    const inner = glyphSpecsForKey(k, ink, c1, core, '#070a12');
    if (!inner.length) return [];
    return [
      ['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: '#070a12', stroke: rim, 'stroke-width': 0.95 }],
      ...inner,
    ];
  }

  const api = {
    draw,
    isEmblemKey,
    defaultProviderForKey,
    hasChit,
    drawChitCanvas,
    chitSvgSpecs,
    tileSvgSpecs,
    staticHtmlSpecs,
    _hexRgb: hexRgb,
  };
  N._graphProviders = api;
  N.providers = api;
})(window);
