(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    HAS_CANVAS, LA_BINS, LA_CELL_H, LA_CELL_W, LA_CHANNEL_NAME, LA_RAMP, LA_STORAGE_KEY,
    LA_TEX_CHANNEL_NAME, LA_TEX_STORAGE_KEY, LA_THEME_ALIASES, getPlasmaBrightnessFactor,
    isGhostBucket, isLightMode, normalizeGraphBgTexture, normalizeGraphBgTheme,
    prefersReducedMotion, getLivingAsciiAtlas, resolveElementSpectrum, resolveThemeRgb,
  } = G;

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
    uniform vec4 uSlosh;
    uniform vec4 uSloshMeta;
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

    // 3-octave macro fbm + 2-octave detail fbm: ~45% lighter GPU ALU, velvety on 5x7 glyphs
    float fbm(vec2 p) {
      float s = 0.0;
      float a = 0.5;
      for (int i = 0; i < 3; i++) {
        s += a * vnoise(p);
        p = p * 2.02 + vec2(17.1, 31.7);
        a *= 0.5;
      }
      return s / 0.875;
    }

    float fbm2(vec2 p) {
      float s = 0.5 * vnoise(p);
      s += 0.25 * vnoise(p * 2.02 + vec2(17.1, 31.7));
      return s / 0.75;
    }

    float luma(vec3 c) {
      return dot(c, vec3(0.2126, 0.7152, 0.0722));
    }

    void main() {
      // Top-down pixel coordinates for crisp 5x7 glyph locking at glyph-native backing scale
      vec2 fragTopPx = vec2(gl_FragCoord.x, uRes.y - gl_FragCoord.y);
      float z = clamp(uZoom, 0.65, 2.0);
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
      vec2 screenCss = cellCenterPx / max(uDpr, 0.25);
      vec2 worldCss = (screenCss - uOrigin) / z;
      vec2 screenNorm = (fragTopPx / max(uRes, vec2(1.0))) - 0.5;

      // Viscous Mercury / Lava Drift: slow downhill advection + syrupy swell projection
      vec2 q = worldCss / 460.0 - uSlosh.zw * 0.16;
      vec2 perpW = vec2(-uWind.y, uWind.x);
      vec2 rq = vec2(dot(q, uWind), dot(q, perpW));

      // Relaxing viscous plasma cadence (delicate, heavy, subtle)
      float speed = mix(0.155, 0.095, uCalm);
      float t = uTime * speed;
      float sub = fbm(rq * 1.95 - vec2(t * 1.25, 0.0)) * 2.0 - 1.0;
      float lean = 0.24 * sin(t * 1.85) + 0.09 * sin(t * 3.7 + 1.3);
      float gustWave = 0.5 + 0.5 * sin(TAU * 1.32 * rq.x - t * 5.2 + sub * 1.45);
      float gustTex = 0.46 + 0.88 * fbm2(rq * 3.15 - vec2(t * 1.9, -t * 0.22));
      float gust = smoothstep(0.22, 0.88, gustWave * gustTex);

      float wave = sin(TAU * (1.18 * rq.x + 0.34 * rq.y) - t * 4.9 + 2.05 * sub);
      float bend = clamp((0.58 * wave + 0.42 * sub + lean) * (0.94 + 0.58 * gust), -1.38, 1.38);
      float windAng = atan(uWind.y, uWind.x);
      float heading = windAng + bend;

      // Viscous Mercury downhill flow alignment + soft cushion rebound wave
      float sloshMag = length(uSlosh.xy);
      float downProj = dot(screenNorm, uSlosh.xy * vec2(1.45, 1.65));
      float reboundRipple = sin(downProj * 8.5 - uSloshMeta.z * 3.4) * (uSloshMeta.x * 0.075 + uSloshMeta.y * 0.155);
      float mercuryPool = clamp(downProj * 0.34, -0.14, 0.32);
      float mercuryCrest = max(0.0, downProj - 0.24) * (0.28 + uSloshMeta.y * 0.55);
      if (sloshMag > 0.015) {
        float sloshAng = atan(uSlosh.y, uSlosh.x);
        float ds = mod(sloshAng - heading + PI, TAU) - PI;
        heading += ds * clamp(sloshMag * 0.52, 0.0, 0.58) + reboundRipple * 0.55;
        gust = clamp(gust + mercuryCrest * 0.42 + uSloshMeta.y * 0.14, 0.0, 1.0);
      }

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
      float tuftMicro = fbm2(fiberUv + vec2(sub * 0.85, -t * 0.52));
      float terrain = smoothstep(0.16, 0.88, mix(clumpMacro, tuftMicro, 0.54));

      // Drifting sun pools + anisotropic school-of-fish glint
      float sunAz = 2.25 + 0.68 * sin(t * 1.1) + 0.16 * sin(t * 2.2 + 1.3);
      float sunEl = 0.78 + 0.22 * sin(t * 1.1 + 2.1);
      vec3 sunDir = normalize(vec3(cos(sunAz), sin(sunAz), sunEl));
      float sunPool = smoothstep(0.26, 0.76, fbm2(rq * 1.28 + vec2(0.0, 5.1) - vec2(t * 0.62, 0.0)));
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

      // Combined field intensity [0..1] with soft molten mercury pooling + rebound swells
      float fieldV = clamp(
        terrain * (0.48 + 0.52 * sunPool)
        + gust * 0.22
        + glint * 0.52
        + pulseBoost * 0.34
        + nodeEnergy * 0.24
        + mInf * 0.22
        + gridSignal * 0.75
        + mercuryPool
        + mercuryCrest * 0.45
        + reboundRipple * 0.48,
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
      c = mix(c, glintCol, clamp(glint * 0.74 + pulseBoost * 0.32 + mInf * 0.22 + mercuryCrest * 0.42, 0.0, 0.82));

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

  function createLivingAsciiGrid(viewport, svg) {
    const noop = {
      syncGraph() {}, syncViewport() {}, onPointerMove() {}, onPointerLeave() {},
      emitPulse() {}, injectSlosh() {}, setGravityTarget() {}, recalibrateTilt() {},
      resize() {}, setTheme() {}, getTheme: () => 'off',
      setTexture(tex) {
        const next = normalizeGraphBgTexture(tex);
        G.currentGraphBgTexture = next;
        try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
        return next;
      },
      getTexture: () => G.currentGraphBgTexture,
      setBrightness() {}, getBrightness: () => 100,
      getPerfStats: () => ({ draws: 0, backingW: 0, backingH: 0, renderScale: 0, targetFps: 0, sloshSpeed: 0, sloshSplash: 0, sensorMode: 'none', webgl: false, sampledNodes: 0 }),
      destroy() {},
    };
    if (!HAS_CANVAS || typeof document === 'undefined' || !viewport || !viewport.parentElement) return noop;
    const surface = viewport.parentElement;
    if (typeof surface.insertBefore !== 'function' || typeof surface.getBoundingClientRect !== 'function') return noop;

    // Seed fast zero-flash paint hint from localStorage; authoritative ui_prefs.json loads via /api/prefs
    let theme = 'krypton';
    let texture = G.currentGraphBgTexture || 'strokes';
    let userSetEpoch = 0;
    let texSetEpoch = 0;
    try {
      const saved = root.localStorage?.getItem(LA_STORAGE_KEY);
      if (saved && LA_THEME_ALIASES[String(saved).trim().toLowerCase()]) {
        theme = normalizeGraphBgTheme(saved);
      }
      const savedTex = root.localStorage?.getItem(LA_TEX_STORAGE_KEY);
      if (savedTex) {
        texture = normalizeGraphBgTexture(savedTex);
        G.currentGraphBgTexture = texture;
      }
    } catch (_) {}
    const storeTex = N.store?.getState?.()?.prefs?.graphBgTexture;
    if (storeTex) {
      texture = normalizeGraphBgTexture(storeTex);
      G.currentGraphBgTexture = texture;
    }

    // Create backing canvas positioned cleanly beneath viewport SVG (no graph toolbar controls; settings-only)
    const canvas = document.createElement('canvas');
    canvas.className = 'living-grid-canvas';
    canvas.setAttribute('aria-hidden', 'true');
    surface.insertBefore(canvas, surface.firstChild);

    let activeAtlas = getLivingAsciiAtlas(texture);
    let gl = null;
    let glState = null;
    let ctx2d = null;
    let destroyed = false;
    let rafId = 0;
    let hiddenReleaseTimer = 0;
    let simTime = 4.2;
    let lastTs = 0;
    let lastDrawTs = 0;
    let drawCount = 0;
    let lastTargetFps = 20;
    let drawDirty = true;
    let originDirty = true;
    let nodesDirty = true;
    let cssW = 0;
    let cssH = 0;
    let surfLeft = 0;
    let surfTop = 0;
    let svgBaseX = 0;
    let svgBaseY = 52;
    let hasSvgBase = false;
    let dpr = 0.72;

    // Glyph-native backing-store pixel caps (5x7 pixel-art glyphs look razor sharp at 1 dot = 1 backing px)
    const MAX_BACKDROP_PIXELS_DESKTOP = 400000;
    const MAX_BACKDROP_PIXELS_MOBILE = 160000;
    const NATIVE_GLYPH_SCALE = 0.72;
    const isCoarsePointer = () => Boolean(
      typeof root.matchMedia === 'function' && root.matchMedia('(pointer: coarse)').matches
    );

    // Smoothly cross-fading elemental plasma spectrum uniforms
    const initSpec = resolveElementSpectrum(theme === 'off' ? 'krypton' : theme);
    const curPri = [...initSpec[0]];
    const curSec = [...initSpec[1]];
    const curCore = [...initSpec[2]];
    let tgtPri = [...initSpec[0]];
    let tgtSec = [...initSpec[1]];
    let tgtCore = [...initSpec[2]];
    let curBright = getPlasmaBrightnessFactor();
    let tgtBright = curBright;

    // Live synced state
    let originX = 0;
    let originY = 52;
    let zoom = 1;
    let targetWindAng = 0.62;
    let curWindAng = 0.62;
    let calmTarget = 0.35;
    let calmCur = 0.35;
    let mouseX = -9999;
    let mouseY = -9999;
    let mouseVx = 0;
    let mouseVy = 0;
    let mouseEnergy = 0;
    let pulseX = 0;
    let pulseY = 0;
    let pulseR = 0;
    let pulseStrength = 0;

    // Viscous Mercury / Lava Drift 2D damped oscillator (zero-alloc scalar state)
    const SLOSH_STIFF = 5.4;
    const SLOSH_DAMP = 2.85;
    const SLOSH_WALL_BOUNCE = 0.28;
    const SLOSH_ADV_GAIN = 0.92;
    const SLOSH_LIM = 1.25;
    let sloshTargetX = 0;
    let sloshTargetY = 0;
    let sloshX = 0;
    let sloshY = 0;
    let sloshVx = 0;
    let sloshVy = 0;
    let sloshAdvX = 0;
    let sloshAdvY = 0;
    let sloshSplash = 0;
    let sloshWavePhase = 0;
    let sloshSpeed = 0;

    // Optional mobile hardware gravity tilt sensor (auto-calibrates around natural ~45deg posture)
    let liveSensorOn = false;
    let sensorMode = 'touch';
    let sensorCleanup = null;
    let neutralX = null;
    let neutralY = null;

    const MAX_SYNC_NODES = 128;
    const nodeUniform = new Float32Array(12 * 4);
    const NODE_PRIO = Object.freeze({ running: 5, failed: 4, blocked: 3, waiting: 2, ok: 1 });
    const rankedScratch = [];
    const lut2d = new Array(16);
    let activeGraphData = { nodes: [], pos: null };

    // Theme cache
    let themeCache = {
      light: false,
      baseBg: [0.082, 0.094, 0.125],
      accent: [0.31, 0.55, 1.0],
      okHue: [0.133, 0.773, 0.369],
    };

    function refreshTheme() {
      const light = isLightMode();
      themeCache = {
        light,
        baseBg: resolveThemeRgb(surface, '--surface-content', light ? [0.965, 0.969, 0.976] : [0.082, 0.094, 0.125]),
        accent: resolveThemeRgb(surface, '--accent-primary', light ? [0.102, 0.451, 0.91] : [0.31, 0.55, 1.0]),
        okHue: resolveThemeRgb(surface, '--stripe-ok', [0.133, 0.773, 0.369]),
      };
      drawDirty = true;
    }

    function stopTiltSensor() {
      if (typeof sensorCleanup === 'function') {
        try { sensorCleanup(); } catch (_) {}
        sensorCleanup = null;
      }
      liveSensorOn = false;
    }

    function applyGravitySample(rawX, rawY) {
      if (!Number.isFinite(rawX) || !Number.isFinite(rawY)) return;
      if (neutralX === null) {
        neutralX = rawX;
        neutralY = rawY;
      }
      // Gentle neutral-posture drift so holding phone naturally at ~45deg stays calm & centered
      neutralX += (rawX - neutralX) * 0.004;
      neutralY += (rawY - neutralY) * 0.004;
      sloshTargetX = Math.max(-1, Math.min(1, (rawX - neutralX) * 1.35));
      sloshTargetY = Math.max(-1, Math.min(1, (rawY - neutralY) * 1.35));
      if (Math.abs(sloshTargetX) > 0.03 || Math.abs(sloshTargetY) > 0.03) {
        schedule();
      }
    }

    function tryStartMobileTiltSensor() {
      if (destroyed || theme === 'off' || document.hidden || prefersReducedMotion() || sensorCleanup) return;
      if (!isCoarsePointer()) return;
      // Respect Permissions-Policy cleanly (zero exceptions/noise inside sandboxed iframes like SafeContentFrame)
      const fp = document.permissionsPolicy || document.featurePolicy;
      if (fp && typeof fp.allowsFeature === 'function' && fp.allowsFeature('accelerometer') === false) {
        sensorMode = 'touch';
        return;
      }
      // Prefer low-power 20Hz GravitySensor on Android Chrome (matches slow Viscous Mercury rhythm)
      if (typeof root.GravitySensor === 'function') {
        try {
          const gs = new root.GravitySensor({ frequency: 20 });
          const onRead = () => {
            liveSensorOn = true;
            sensorMode = 'gravity';
            applyGravitySample(-gs.x / 9.81, gs.y / 9.81);
          };
          const onErr = () => {
            try { gs.stop(); } catch (_) {}
            sensorCleanup = null;
            liveSensorOn = false;
            sensorMode = 'touch';
          };
          gs.addEventListener('reading', onRead);
          gs.addEventListener('error', onErr);
          sensorCleanup = () => {
            gs.removeEventListener?.('reading', onRead);
            gs.removeEventListener?.('error', onErr);
            try { gs.stop(); } catch (_) {}
          };
          gs.start();
          return;
        } catch (_) {
          sensorCleanup = null;
        }
      }
      // Fallback: DeviceOrientationEvent (works on standalone HTTPS tabs; iOS requires explicit gesture permission)
      if (typeof root.DeviceOrientationEvent !== 'undefined'
          && typeof root.DeviceOrientationEvent.requestPermission !== 'function'
          && typeof root.addEventListener === 'function') {
        let lastOrientTs = 0;
        const onOrient = (ev) => {
          if (ev.gamma == null || ev.beta == null) return;
          const now = Date.now();
          if (now - lastOrientTs < 45) return; // cap at ~22Hz
          lastOrientTs = now;
          liveSensorOn = true;
          sensorMode = 'orientation';
          applyGravitySample(ev.gamma / 55, (ev.beta - 45) / 55);
        };
        root.addEventListener('deviceorientation', onOrient, { passive: true });
        sensorCleanup = () => root.removeEventListener?.('deviceorientation', onOrient);
      }
    }

    function initWebGL() {
      try {
        const opts = { alpha: false, antialias: false, depth: false, stencil: false, powerPreference: 'low-power', preserveDrawingBuffer: false };
        const ctx = canvas.getContext('webgl', opts) || canvas.getContext('experimental-webgl', opts);
        if (!ctx) return false;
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
        ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, activeAtlas.width, activeAtlas.height, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, activeAtlas.data);

        const u = (name) => ctx.getUniformLocation(prog, name);
        gl = ctx;
        glState = {
          prog, buf, tex, aPos,
          uAtlas: u('uAtlas'), uRes: u('uRes'), uOrigin: u('uOrigin'), uWind: u('uWind'),
          uDpr: u('uDpr'), uZoom: u('uZoom'), uTime: u('uTime'),
          uLight: u('uLight'), uCalm: u('uCalm'), uBrightness: u('uBrightness'), uBaseBg: u('uBaseBg'), uAccent: u('uAccent'),
          uOkHue: u('uOkHue'), uPriCol: u('uPriCol'), uSecCol: u('uSecCol'), uCoreCol: u('uCoreCol'),
          uMouse: u('uMouse'), uMouseEnergy: u('uMouseEnergy'), uPulse: u('uPulse'),
          uSlosh: u('uSlosh'), uSloshMeta: u('uSloshMeta'), uNodes: u('uNodes'),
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
        ctx2d = canvas.getContext('2d', { alpha: false });
        return Boolean(ctx2d);
      } catch (_) {
        ctx2d = null;
        return false;
      }
    }

    const hasRenderer = initWebGL() || initCanvas2D();

    function releaseBackingStore() {
      if (canvas.width !== 0 || canvas.height !== 0) {
        canvas.width = 0;
        canvas.height = 0;
      }
      cssW = 0;
      cssH = 0;
    }

    function computeRenderScale(w, h) {
      const area = Math.max(1, w * h);
      const budget = (isCoarsePointer() || Math.max(w, h) <= 920)
        ? MAX_BACKDROP_PIXELS_MOBILE
        : MAX_BACKDROP_PIXELS_DESKTOP;
      const budgetScale = Math.sqrt(budget / area);
      return Math.max(0.28, Math.min(NATIVE_GLYPH_SCALE, budgetScale));
    }

    function measureOriginBase() {
      const sr = surface.getBoundingClientRect();
      surfLeft = sr.left || 0;
      surfTop = sr.top || 0;
      if (svg && typeof svg.getBoundingClientRect === 'function' && !svg.classList.contains('hidden')) {
        const vr = svg.getBoundingClientRect();
        svgBaseX = (vr.left - surfLeft) + (viewport.scrollLeft || 0);
        svgBaseY = (vr.top - surfTop) + (viewport.scrollTop || 0);
        hasSvgBase = true;
      } else {
        svgBaseX = 0;
        svgBaseY = 52;
        hasSvgBase = false;
      }
    }

    function syncOriginAndNodes() {
      if (!originDirty && !nodesDirty) return;
      if (originDirty) {
        if (!hasSvgBase) measureOriginBase();
        originX = svgBaseX - (viewport.scrollLeft || 0);
        originY = svgBaseY - (viewport.scrollTop || 0);
        originDirty = false;
      }
      if (!nodesDirty) return;
      nodesDirty = false;
      nodeUniform.fill(0);
      const { nodes, pos } = activeGraphData;
      if (!nodes || !nodes.length || !pos) return;
      let count = 0;
      const limX = (cssW || 1200) + 220;
      const limY = (cssH || 900) + 220;
      const limit = Math.min(nodes.length, MAX_SYNC_NODES);
      for (let i = 0; i < limit; i++) {
        const n = nodes[i];
        const b = pos.get(n.key);
        if (!b) continue;
        const p = NODE_PRIO[n.bucket] || 0;
        if (p <= 0) continue;
        const cx = originX + (b.x + b.w * 0.5) * zoom;
        const cy = originY + (b.y + b.h * 0.5) * zoom;
        if (cx < -220 || cy < -220 || cx > limX || cy > limY) continue;
        const rad = Math.max(90, Math.min(185, Math.max(b.w, b.h) * 0.82 * zoom));
        const k = n.bucket === 'running' ? 2.0 : n.bucket === 'ok' ? 1.0 : n.bucket === 'failed' ? -2.0 : -1.0;
        let slot = rankedScratch[count];
        if (!slot) {
          slot = { p: 0, cx: 0, cy: 0, rad: 0, k: 0 };
          rankedScratch[count] = slot;
        }
        slot.p = p;
        slot.cx = cx;
        slot.cy = cy;
        slot.rad = rad;
        slot.k = k;
        count += 1;
      }
      rankedScratch.length = count;
      if (count > 1) rankedScratch.sort((a, b) => b.p - a.p);
      const emit = Math.min(12, count);
      for (let i = 0; i < emit; i++) {
        const r = rankedScratch[i];
        const off = i * 4;
        nodeUniform[off] = r.cx;
        nodeUniform[off + 1] = r.cy;
        nodeUniform[off + 2] = r.rad;
        nodeUniform[off + 3] = r.k;
      }
    }

    function resize() {
      if (destroyed) return;
      if (theme === 'off') {
        releaseBackingStore();
        return;
      }
      const r = surface.getBoundingClientRect();
      surfLeft = r.left || 0;
      surfTop = r.top || 0;
      const w = Math.floor(r.width || surface.clientWidth || 0);
      const h = Math.floor(r.height || surface.clientHeight || 0);
      if (w < 8 || h < 8) return;
      const nextScale = computeRenderScale(w, h);
      const pw = Math.max(1, Math.round(w * nextScale));
      const ph = Math.max(1, Math.round(h * nextScale));
      if (w !== cssW || h !== cssH || Math.abs(nextScale - dpr) > 0.002 || canvas.width !== pw || canvas.height !== ph) {
        cssW = w;
        cssH = h;
        dpr = nextScale;
        canvas.width = pw;
        canvas.height = ph;
        if (gl) gl.viewport(0, 0, pw, ph);
      }
      hasSvgBase = false;
      originDirty = true;
      nodesDirty = true;
      drawDirty = true;
      if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') {
        syncOriginAndNodes();
        drawFrame();
      }
    }

    function isSurfaceVisible() {
      if (destroyed || theme === 'off' || !hasRenderer || document.hidden || !canvas.isConnected) return false;
      if (typeof surface.closest === 'function' && surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden')) return false;
      return cssW > 8 && cssH > 8;
    }

    function drawWebGL() {
      if (!gl || !glState || theme === 'off' || canvas.width < 1 || canvas.height < 1) return;
      syncOriginAndNodes();
      const bg = themeCache.baseBg;
      const ac = themeCache.accent;
      const ok = themeCache.okHue;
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
      gl.uniform1f(glState.uLight, themeCache.light ? 1.0 : 0.0);
      gl.uniform1f(glState.uCalm, calmCur);
      gl.uniform1f(glState.uBrightness, curBright);
      gl.uniform3f(glState.uBaseBg, bg[0], bg[1], bg[2]);
      gl.uniform3f(glState.uAccent, ac[0], ac[1], ac[2]);
      gl.uniform3f(glState.uOkHue, ok[0], ok[1], ok[2]);
      gl.uniform3f(glState.uPriCol, curPri[0], curPri[1], curPri[2]);
      gl.uniform3f(glState.uSecCol, curSec[0], curSec[1], curSec[2]);
      gl.uniform3f(glState.uCoreCol, curCore[0], curCore[1], curCore[2]);
      gl.uniform4f(glState.uMouse, mouseX, mouseY, mouseVx, mouseVy);
      gl.uniform1f(glState.uMouseEnergy, mouseEnergy);
      gl.uniform4f(glState.uPulse, pulseX, pulseY, pulseR, pulseStrength);
      gl.uniform4f(glState.uSlosh, sloshX, sloshY, sloshAdvX, sloshAdvY);
      gl.uniform4f(glState.uSloshMeta, sloshSpeed, sloshSplash, sloshWavePhase, Math.min(1, sloshSpeed * 0.45 + sloshSplash));
      gl.uniform4fv(glState.uNodes, nodeUniform);
      gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
      drawCount += 1;
      drawDirty = false;
    }

    function drawCanvas2D() {
      if (!ctx2d || cssW < 8 || cssH < 8 || theme === 'off' || canvas.width < 1 || canvas.height < 1) return;
      syncOriginAndNodes();
      const [br, bg, bb] = themeCache.baseBg;
      ctx2d.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx2d.fillStyle = `rgb(${Math.round(br * 255)},${Math.round(bg * 255)},${Math.round(bb * 255)})`;
      ctx2d.fillRect(0, 0, cssW, cssH);
      const stepX = Math.max(10, Math.round(12 * zoom));
      const stepY = Math.max(13, Math.round(16 * zoom));
      const wx = Math.cos(curWindAng);
      const wy = Math.sin(curWindAng);
      const t = simTime * 0.14;
      const light = themeCache.light;
      const brGain = curBright > 1 ? (1 + (curBright - 1) * 0.38) : 1;
      const lMul = light ? 0.72 : 1;
      // Precompute 16-bin quantized RGBA palette once per frame (zero per-cell string GC!)
      for (let bi = 0; bi < 16; bi++) {
        const fv = (bi + 0.5) / 16;
        const mixS = Math.min(1, fv * 0.55);
        const cr = Math.min(255, Math.round(((curPri[0] * (1 - mixS) + curSec[0] * mixS) * lMul * brGain) * 255));
        const cg = Math.min(255, Math.round(((curPri[1] * (1 - mixS) + curSec[1] * mixS) * lMul * brGain) * 255));
        const cb = Math.min(255, Math.round(((curPri[2] * (1 - mixS) + curSec[2] * mixS) * lMul * brGain) * 255));
        const baseAlpha = light ? (0.14 + 0.32 * fv) : (0.18 + 0.46 * fv);
        const alpha = Math.max(0.03, Math.min(1, baseAlpha * curBright)).toFixed(2);
        lut2d[bi] = `rgba(${cr},${cg},${cb},${alpha})`;
      }
      const sloshMag = Math.hypot(sloshX, sloshY);
      const sloshAng = sloshMag > 0.02 ? Math.atan2(sloshY, sloshX) : curWindAng;
      const invW = 1 / Math.max(1, cssW);
      const invH = 1 / Math.max(1, cssH);
      ctx2d.lineCap = 'round';
      for (let y = (originY % stepY) - stepY; y < cssH + stepY; y += stepY) {
        const ny = y * invH - 0.5;
        for (let x = (originX % stepX) - stepX; x < cssW + stepX; x += stepX) {
          const nx = x * invW - 0.5;
          const qx = (x - originX) / (440 * zoom) - sloshAdvX * 0.16;
          const qy = (y - originY) / (440 * zoom) - sloshAdvY * 0.16;
          const rqx = qx * wx + qy * wy;
          const rqy = -qx * wy + qy * wx;
          const sub = Math.sin(rqx * 6.0 - t * 1.9) * Math.cos(rqy * 5.2 + t * 0.8);
          const wave = Math.sin(6.283 * (1.15 * rqx + 0.32 * rqy) - t * 5.0 + 1.7 * sub);
          const gust = 0.5 + 0.5 * Math.sin(6.283 * 1.32 * rqx - t * 5.2 + sub);
          let ang = curWindAng + (0.58 * wave + 0.35 * sub) * (0.9 + 0.48 * gust);
          const downProj = nx * sloshX * 1.45 + ny * sloshY * 1.65;
          const rebound = Math.sin(downProj * 8.5 - sloshWavePhase * 3.4) * (sloshSpeed * 0.075 + sloshSplash * 0.155);
          if (sloshMag > 0.02) {
            const ds = ((sloshAng - ang + Math.PI) % (Math.PI * 2) + Math.PI * 2) % (Math.PI * 2) - Math.PI;
            ang += ds * Math.min(0.55, sloshMag * 0.5) + rebound * 0.5;
          }
          const dxm = x - mouseX;
          const dym = y - mouseY;
          const dm2 = dxm * dxm + dym * dym;
          const mInf = mouseEnergy > 0.01 && dm2 < 90000 ? mouseEnergy * Math.exp(-dm2 / (145 * 145)) : 0;
          if (mInf > 0.02) ang += mInf * 0.85;
          const pool = Math.max(-0.14, Math.min(0.32, downProj * 0.34));
          const v = Math.max(0.08, Math.min(1, 0.34 + 0.40 * (0.5 + 0.5 * wave) + 0.24 * gust + 0.28 * mInf + pool + rebound * 0.45));
          const colCss = lut2d[Math.min(15, (v * 16) | 0)];
          if (texture === 'strokes' || !activeAtlas?.spans) {
            const len = (2.2 + v * 3.6) * zoom;
            const dx = Math.cos(ang) * len;
            const dy = Math.sin(ang) * len;
            ctx2d.strokeStyle = colCss;
            ctx2d.lineWidth = Math.max(1, (0.9 + v * 1.1) * zoom);
            ctx2d.beginPath();
            ctx2d.moveTo(x - dx, y - dy);
            ctx2d.lineTo(x + dx, y + dy);
            ctx2d.stroke();
          } else {
            const theta = ((Math.atan2(-Math.sin(ang), Math.cos(ang)) % Math.PI) + Math.PI) % Math.PI;
            const bin = Math.floor(theta / (Math.PI / LA_BINS) + 0.5) % LA_BINS;
            const idx = v > 0.14
              ? (LA_RAMP.length + (v < 0.28 ? 0 : v < 0.50 ? 1 : v < 0.74 ? 2 : 3) * LA_BINS + bin)
              : Math.min(LA_RAMP.length - 1, Math.max(0, Math.floor(v * LA_RAMP.length)));
            const glyphSpans = activeAtlas.spans[idx];
            if (!glyphSpans || !glyphSpans.length) continue;
            const dot = Math.max(1, 1.15 * zoom);
            const bx = x - (LA_CELL_W * dot) * 0.5;
            const by = y - (LA_CELL_H * dot) * 0.5;
            ctx2d.fillStyle = colCss;
            for (let si = 0; si < glyphSpans.length; si++) {
              const sp = glyphSpans[si];
              ctx2d.fillRect(bx + sp[0] * dot, by + sp[1] * dot, sp[2] * dot, dot);
            }
          }
        }
      }
      drawCount += 1;
      drawDirty = false;
    }

    function drawFrame() {
      if (destroyed || theme === 'off' || !hasRenderer || cssW < 8 || cssH < 8) return;
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
    }

    function stopLoop() {
      if (rafId && typeof root.cancelAnimationFrame === 'function') {
        root.cancelAnimationFrame(rafId);
      }
      rafId = 0;
    }

    function stepViscousPhysics(dt) {
      // Relax touch/scroll lean back toward zero when hardware gravity sensor isn't actively driving
      if (!liveSensorOn) {
        const relax = Math.exp(-dt * 2.4);
        sloshTargetX *= relax;
        sloshTargetY *= relax;
        if (Math.abs(sloshTargetX) < 0.002) sloshTargetX = 0;
        if (Math.abs(sloshTargetY) < 0.002) sloshTargetY = 0;
      }
      const ax = (sloshTargetX - sloshX) * SLOSH_STIFF - sloshVx * SLOSH_DAMP;
      const ay = (sloshTargetY - sloshY) * SLOSH_STIFF - sloshVy * SLOSH_DAMP;
      sloshVx += ax * dt;
      sloshVy += ay * dt;
      sloshX += sloshVx * dt;
      sloshY += sloshVy * dt;

      if (sloshX > SLOSH_LIM) { sloshX = SLOSH_LIM; sloshSplash = Math.min(1, sloshSplash + Math.abs(sloshVx) * 0.25); sloshVx = -sloshVx * SLOSH_WALL_BOUNCE; }
      else if (sloshX < -SLOSH_LIM) { sloshX = -SLOSH_LIM; sloshSplash = Math.min(1, sloshSplash + Math.abs(sloshVx) * 0.25); sloshVx = -sloshVx * SLOSH_WALL_BOUNCE; }
      if (sloshY > SLOSH_LIM) { sloshY = SLOSH_LIM; sloshSplash = Math.min(1, sloshSplash + Math.abs(sloshVy) * 0.25); sloshVy = -sloshVy * SLOSH_WALL_BOUNCE; }
      else if (sloshY < -SLOSH_LIM) { sloshY = -SLOSH_LIM; sloshSplash = Math.min(1, sloshSplash + Math.abs(sloshVy) * 0.25); sloshVy = -sloshVy * SLOSH_WALL_BOUNCE; }

      sloshSpeed = Math.hypot(sloshVx, sloshVy);
      sloshSplash = Math.min(1, Math.max(0, sloshSplash * Math.exp(-dt * 2.1) + Math.min(0.28, sloshSpeed * 0.35 * dt)));
      if (sloshSpeed < 0.002 && Math.abs(sloshX) < 0.002 && Math.abs(sloshY) < 0.002 && !liveSensorOn) {
        sloshVx = 0; sloshVy = 0; sloshX = 0; sloshY = 0; sloshSpeed = 0;
      } else {
        sloshAdvX = Math.max(-240, Math.min(240, sloshAdvX + (sloshX * SLOSH_ADV_GAIN + sloshVx * 0.32) * dt));
        sloshAdvY = Math.max(-240, Math.min(240, sloshAdvY + (sloshY * SLOSH_ADV_GAIN + sloshVy * 0.32) * dt));
      }
      sloshWavePhase = (sloshWavePhase + dt * (0.85 + sloshSpeed * 1.15)) % 628.3185;
    }

    function targetFrameIntervalMs() {
      const colDelta = Math.abs(tgtPri[0] - curPri[0]) + Math.abs(tgtPri[1] - curPri[1])
        + Math.abs(tgtPri[2] - curPri[2]) + Math.abs(tgtBright - curBright);
      const interactive = sloshSpeed > 0.06 || sloshSplash > 0.06 || mouseEnergy > 0.08
        || pulseStrength > 0.04 || colDelta > 0.015;
      if (!gl) return interactive ? 60 : 100;
      if (interactive) return 33; // 30 FPS silky viscous response during flick / slosh / pulse / crossfade
      if (calmCur > 0.65) return 80; // 12.5 FPS ultra-light calm drift
      return 55; // ~18 FPS relaxing Viscous Mercury ambient cadence
    }

    function tick(now) {
      rafId = 0;
      if (!isSurfaceVisible()) return;
      const ts = typeof now === 'number' ? now : (typeof performance !== 'undefined' ? performance.now() : Date.now());
      const minInterval = targetFrameIntervalMs();
      lastTargetFps = Math.round(1000 / minInterval);
      // Respect frame cadence cleanly; only immediate structural dirty flags (theme/texture/resize) fast-path
      if (!drawDirty && lastDrawTs && (ts - lastDrawTs) < minInterval) {
        if (!prefersReducedMotion() && isSurfaceVisible() && typeof root.requestAnimationFrame === 'function') {
          rafId = root.requestAnimationFrame(tick);
        }
        return;
      }
      const dt = lastTs ? Math.min(0.08, Math.max(0.004, (ts - lastTs) / 1000)) : 0.033;
      lastTs = ts;
      lastDrawTs = ts;
      simTime += dt;
      curWindAng += (targetWindAng - curWindAng) * Math.min(1, dt * 2.0);
      calmCur += (calmTarget - calmCur) * Math.min(1, dt * 1.6);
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
        pulseR += dt * 340;
        pulseStrength = Math.max(0, pulseStrength - dt * 0.88);
      } else {
        pulseStrength = 0;
      }
      stepViscousPhysics(dt);
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
      if (!prefersReducedMotion() && isSurfaceVisible() && typeof root.requestAnimationFrame === 'function') {
        rafId = root.requestAnimationFrame(tick);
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
      if (typeof root.requestAnimationFrame !== 'function') return;
      lastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
      rafId = root.requestAnimationFrame(tick);
    }

    function syncSettingsButtons(activeTheme) {
      if (typeof document.querySelectorAll !== 'function') return;
      document.querySelectorAll('[data-pref-graph-bg]').forEach((btn) => {
        const isOn = normalizeGraphBgTheme(btn.getAttribute('data-pref-graph-bg')) === activeTheme;
        btn.classList.toggle('active', isOn);
        btn.setAttribute('aria-pressed', String(isOn));
      });
    }

    function syncTextureButtons(activeTexture) {
      if (typeof document.querySelectorAll !== 'function') return;
      document.querySelectorAll('[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]').forEach((btn) => {
        const raw = btn.getAttribute('data-pref-graph-tex')
          || btn.getAttribute('data-pref-graph-texture')
          || btn.getAttribute('data-pref-graph-bg-texture');
        const isOn = normalizeGraphBgTexture(raw) === activeTexture;
        btn.classList.toggle('active', isOn);
        btn.setAttribute('aria-pressed', String(isOn));
      });
    }

    function applyThemeVisuals(instant = false) {
      surface.setAttribute('data-living-grid', theme);
      surface.setAttribute('data-living-texture', texture);
      canvas.style.display = theme === 'off' || !hasRenderer ? 'none' : '';
      syncSettingsButtons(theme);
      syncTextureButtons(texture);
      N.ui?.setPlasmaSliderHue?.(theme);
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

    let bc = null;
    let texBc = null;
    try {
      if (typeof root.BroadcastChannel === 'function') {
        bc = new root.BroadcastChannel(LA_CHANNEL_NAME);
        bc.onmessage = (ev) => {
          const incoming = ev?.data?.graph_bg_theme;
          if (incoming) setTheme(incoming, { persist: false, fromServer: true, broadcast: false });
        };
        texBc = new root.BroadcastChannel(LA_TEX_CHANNEL_NAME);
        texBc.onmessage = (ev) => {
          const incomingTex = ev?.data?.graph_bg_texture;
          if (incomingTex) setTexture(incomingTex, { persist: false, fromServer: true, broadcast: false });
        };
      }
    } catch (_) {}

    function setTexture(nextTex, opts = {}) {
      const next = normalizeGraphBgTexture(nextTex);
      const changed = next !== texture || activeAtlas?.texture !== next;
      if (!opts.fromServer) texSetEpoch += 1;
      texture = next;
      G.currentGraphBgTexture = next;
      try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
      const nextAtlas = getLivingAsciiAtlas(next);
      activeAtlas = nextAtlas;
      surface.setAttribute('data-living-texture', next);
      syncTextureButtons(next);
      if (gl && glState?.tex && changed) {
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, nextAtlas.width, nextAtlas.height, 0, gl.RGBA, gl.UNSIGNED_BYTE, nextAtlas.data);
      }
      if (theme !== 'off') {
        drawDirty = true;
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
      }
      if (opts.broadcast !== false && texBc) {
        try { texBc.postMessage({ graph_bg_texture: next }); } catch (_) {}
      }
      return next;
    }

    function setTheme(nextTheme, opts = {}) {
      const next = normalizeGraphBgTheme(nextTheme);
      const wasOff = theme === 'off';
      if (!opts.fromServer) userSetEpoch += 1;
      theme = next;
      try { root.localStorage?.setItem(LA_STORAGE_KEY, next); } catch (_) {}
      applyThemeVisuals(Boolean(opts.instant || wasOff));
      if (theme === 'off') {
        stopLoop();
        stopTiltSensor();
        releaseBackingStore();
      } else {
        refreshTheme();
        resize();
        drawDirty = true;
        tryStartMobileTiltSensor();
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphBgTheme: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_theme: next })).catch(() => {});
      }
      if (opts.broadcast !== false && bc) {
        try { bc.postMessage({ graph_bg_theme: next }); } catch (_) {}
      }
      return next;
    }

    function setBrightness(pct, opts = {}) {
      const n = Number(pct);
      const next = Number.isFinite(n) && n > 0 ? Math.max(0.2, Math.min(2.0, n / 100)) : 1;
      tgtBright = next;
      if (opts.instant || prefersReducedMotion()) curBright = next;
      if (theme !== 'off') {
        drawDirty = true;
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
      return Math.round(next * 100);
    }

    function bindSettingsControls() {
      if (typeof document.querySelectorAll !== 'function') return;
      document.querySelectorAll('[data-pref-graph-bg]').forEach((btn) => {
        if (btn.dataset.prefGraphBgBound === '1') return;
        btn.dataset.prefGraphBgBound = '1';
        btn.addEventListener('click', (e) => {
          e.stopPropagation();
          setTheme(btn.getAttribute('data-pref-graph-bg'), { persist: true });
        });
      });
      document.querySelectorAll('[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]').forEach((btn) => {
        if (btn.dataset.prefGraphTexBound === '1') return;
        btn.dataset.prefGraphTexBound = '1';
        btn.addEventListener('click', (e) => {
          e.stopPropagation();
          const raw = btn.getAttribute('data-pref-graph-tex')
            || btn.getAttribute('data-pref-graph-texture')
            || btn.getAttribute('data-pref-graph-bg-texture');
          setTexture(raw, { persist: true });
        });
      });
      syncSettingsButtons(theme);
      syncTextureButtons(texture);
    }

    function hydrateFromServerPrefs(instant = false) {
      if (!N.api?.getPrefs) return;
      const epochAtReq = userSetEpoch;
      const texEpochAtReq = texSetEpoch;
      Promise.resolve(N.api.getPrefs())
        .then((d) => {
          if (destroyed || !d || typeof d !== 'object') return;
          if (epochAtReq === userSetEpoch) {
            const raw = d.graph_bg_theme ?? d.graphBgTheme;
            if (raw && LA_THEME_ALIASES[String(raw).trim().toLowerCase()]) {
              setTheme(raw, { persist: false, fromServer: true, broadcast: false, instant });
            }
          }
          if (texEpochAtReq === texSetEpoch) {
            const rawTex = d.graph_bg_texture ?? d.graphBgTexture;
            if (rawTex) {
              setTexture(rawTex, { persist: false, fromServer: true, broadcast: false });
            }
          }
        })
        .catch(() => {});
    }

    // Handle WebGL context loss/restore cleanly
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

    // Observe surface resizes, theme mutations, and tab visibility
    let ro = null;
    if (typeof root.ResizeObserver === 'function') {
      ro = new root.ResizeObserver(() => {
        resize();
        schedule();
      });
      ro.observe(surface);
    }
    let mo = null;
    if (typeof root.MutationObserver === 'function' && document.documentElement) {
      mo = new root.MutationObserver(() => {
        refreshTheme();
        if (theme !== 'off') {
          drawDirty = true;
          schedule();
        }
      });
      mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class'] });
    }
    const onVis = () => {
      if (document.hidden) {
        stopLoop();
        stopTiltSensor();
        clearTimeout(hiddenReleaseTimer);
        hiddenReleaseTimer = setTimeout(() => {
          if (document.hidden && !destroyed) releaseBackingStore();
        }, 4000);
      } else {
        clearTimeout(hiddenReleaseTimer);
        hiddenReleaseTimer = 0;
        refreshTheme();
        resize();
        tryStartMobileTiltSensor();
        schedule();
        hydrateFromServerPrefs(false);
      }
    };
    const onFocus = () => {
      if (!document.hidden) hydrateFromServerPrefs(false);
    };
    const onPageHide = () => {
      stopLoop();
      stopTiltSensor();
    };
    document.addEventListener('visibilitychange', onVis);
    if (typeof root.addEventListener === 'function') {
      root.addEventListener('focus', onFocus);
      root.addEventListener('pagehide', onPageHide);
    }

    let subtabMo = null;
    const subtabPanel = typeof surface.closest === 'function' ? surface.closest('.subtab-panel') : null;
    if (subtabPanel && typeof root.MutationObserver === 'function') {
      subtabMo = new root.MutationObserver(() => {
        if (subtabPanel.classList.contains('active')) {
          resize();
          tryStartMobileTiltSensor();
          schedule();
        } else {
          stopLoop();
          stopTiltSensor();
        }
      });
      subtabMo.observe(subtabPanel, { attributes: true, attributeFilter: ['class'] });
    }

    refreshTheme();
    bindSettingsControls();
    applyThemeVisuals(true);
    resize();
    tryStartMobileTiltSensor();
    schedule();
    hydrateFromServerPrefs(true);

    const api = {
      syncGraph({ orientation: orient, zoom: z, nodes, pos }) {
        zoom = Math.max(0.65, Math.min(2.0, Number(z) || 1));
        targetWindAng = orient === 'LR' ? 0.24 : 0.62;
        const list = Array.isArray(nodes) ? nodes : [];
        let hasRunning = false;
        let allDone = list.length > 0;
        let sampled = list;
        if (list.length > MAX_SYNC_NODES) {
          const hot = [];
          for (let i = 0; i < list.length; i++) {
            const n = list[i];
            if (n.bucket === 'running') hasRunning = true;
            if (allDone && n.bucket !== 'ok' && !isGhostBucket(n.bucket)) allDone = false;
            if ((NODE_PRIO[n.bucket] || 0) >= 3 && (!pos || pos.has(n.key))) hot.push(n);
          }
          if (hot.length >= MAX_SYNC_NODES) {
            sampled = new Array(MAX_SYNC_NODES);
            for (let i = 0; i < MAX_SYNC_NODES; i++) sampled[i] = hot[Math.floor((i * hot.length) / MAX_SYNC_NODES)];
          } else {
            sampled = hot;
            for (let i = 0; i < MAX_SYNC_NODES && sampled.length < MAX_SYNC_NODES; i++) {
              const cand = list[Math.floor((i * list.length) / MAX_SYNC_NODES)];
              const p = NODE_PRIO[cand.bucket] || 0;
              if (p > 0 && p < 3 && (!pos || pos.has(cand.key))) sampled.push(cand);
            }
          }
        } else {
          for (let i = 0; i < list.length; i++) {
            const b = list[i].bucket;
            if (b === 'running') hasRunning = true;
            if (allDone && b !== 'ok' && !isGhostBucket(b)) allDone = false;
          }
        }
        activeGraphData = { nodes: sampled, pos: pos || null };
        calmTarget = hasRunning ? 0.08 : (allDone ? 0.82 : 0.35);
        hasSvgBase = false;
        originDirty = true;
        nodesDirty = true;
        drawDirty = true;
        if (theme !== 'off') {
          if (cssW < 8 || cssH < 8) resize();
          if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') {
            syncOriginAndNodes();
            drawFrame();
          } else {
            schedule();
          }
        }
      },
      syncViewport(nextZoom) {
        if (typeof nextZoom === 'number' && nextZoom > 0 && nextZoom !== zoom) {
          zoom = nextZoom;
          hasSvgBase = false;
        }
        originDirty = true;
        nodesDirty = true;
        if (theme !== 'off') {
          if (prefersReducedMotion()) {
            syncOriginAndNodes();
            drawFrame();
          } else {
            schedule();
          }
        }
      },
      injectSlosh(ix, iy, leanX, leanY) {
        if (theme === 'off' || !hasRenderer || prefersReducedMotion()) return;
        const dx = Number(ix) || 0;
        const dy = Number(iy) || 0;
        if (dx || dy) {
          sloshVx = Math.max(-3.6, Math.min(3.6, sloshVx + dx));
          sloshVy = Math.max(-3.6, Math.min(3.6, sloshVy + dy));
          sloshSplash = Math.min(1, sloshSplash + Math.hypot(dx, dy) * 0.06);
        }
        if (!liveSensorOn && typeof leanX === 'number' && typeof leanY === 'number') {
          sloshTargetX = Math.max(-0.85, Math.min(0.85, leanX));
          sloshTargetY = Math.max(-0.85, Math.min(0.85, leanY));
        }
        schedule();
      },
      setGravityTarget(gx, gy) {
        if (theme === 'off' || !hasRenderer || prefersReducedMotion()) return;
        sloshTargetX = Math.max(-1, Math.min(1, Number(gx) || 0));
        sloshTargetY = Math.max(-1, Math.min(1, Number(gy) || 0));
        schedule();
      },
      recalibrateTilt() {
        neutralX = null;
        neutralY = null;
        if (!liveSensorOn) {
          sloshTargetX = 0;
          sloshTargetY = 0;
        }
      },
      onPointerMove(clientX, clientY) {
        if (theme === 'off' || !hasRenderer) return;
        const nx = clientX - surfLeft;
        const ny = clientY - surfTop;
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
          pulseX = clientOrBoxX - surfLeft;
          pulseY = clientOrBoxY - surfTop;
        }
        pulseR = 12;
        pulseStrength = Math.min(1.0, Math.max(0.2, strength));
        sloshSplash = Math.min(1, sloshSplash + strength * 0.14);
        drawDirty = true;
        schedule();
      },
      resize,
      setTheme,
      getTheme: () => theme,
      setTexture,
      getTexture: () => texture,
      setBrightness,
      getBrightness: () => Math.round(tgtBright * 100),
      getPerfStats: () => ({
        draws: drawCount,
        backingW: canvas.width,
        backingH: canvas.height,
        renderScale: Number(dpr.toFixed(3)),
        targetFps: lastTargetFps,
        sloshSpeed: Number(sloshSpeed.toFixed(3)),
        sloshSplash: Number(sloshSplash.toFixed(3)),
        sensorMode,
        webgl: Boolean(gl),
        sampledNodes: activeGraphData.nodes.length,
      }),
      hydrateFromServerPrefs,
      destroy() {
        destroyed = true;
        stopLoop();
        stopTiltSensor();
        clearTimeout(hiddenReleaseTimer);
        ro?.disconnect();
        mo?.disconnect();
        subtabMo?.disconnect();
        try { bc?.close(); } catch (_) {}
        try { texBc?.close(); } catch (_) {}
        document.removeEventListener('visibilitychange', onVis);
        if (typeof root.removeEventListener === 'function') {
          root.removeEventListener('focus', onFocus);
          root.removeEventListener('pagehide', onPageHide);
        }
        if (gl && glState) {
          try {
            if (glState.tex) gl.deleteTexture(glState.tex);
            if (glState.buf) gl.deleteBuffer(glState.buf);
            if (glState.prog) gl.deleteProgram(glState.prog);
            gl.getExtension('WEBGL_lose_context')?.loseContext?.();
          } catch (_) {}
        }
        gl = null;
        glState = null;
        ctx2d = null;
        activeGraphData = { nodes: [], pos: null };
        rankedScratch.length = 0;
        releaseBackingStore();
        canvas.remove();
      },
    };
    N.livingGrid = api;
    return api;
  }


  G.createLivingAsciiGrid = createLivingAsciiGrid;
})(window);
