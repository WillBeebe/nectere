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

  function createLivingAsciiGrid(viewport, svg) {
    const noop = {
      syncGraph() {}, syncViewport() {}, onPointerMove() {}, onPointerLeave() {},
      emitPulse() {}, resize() {}, setTheme() {}, getTheme: () => 'off',
      setTexture(tex) {
        const next = normalizeGraphBgTexture(tex);
        G.currentGraphBgTexture = next;
        try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
        return next;
      },
      getTexture: () => G.currentGraphBgTexture,
      setBrightness() {}, getBrightness: () => 100, destroy() {},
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
    let simTime = 4.2;
    let lastTs = 0;
    let last2dTs = 0;
    let cssW = 0;
    let cssH = 0;
    let dpr = 1;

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
    const nodeUniform = new Float32Array(12 * 4);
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
      if (svg && typeof svg.getBoundingClientRect === 'function' && !svg.classList.contains('hidden')) {
        const vr = svg.getBoundingClientRect();
        originX = vr.left - sr.left;
        originY = vr.top - sr.top;
      } else {
        originX = -viewport.scrollLeft;
        originY = 52 - viewport.scrollTop;
      }
      nodeUniform.fill(0);
      const { nodes, pos } = activeGraphData;
      if (!nodes || !nodes.length || !pos) return;
      const prio = { running: 5, failed: 4, blocked: 3, waiting: 2, ok: 1 };
      const ranked = [];
      for (let i = 0; i < nodes.length; i++) {
        const n = nodes[i];
        const b = pos.get(n.key);
        if (!b) continue;
        const p = prio[n.bucket] || 0;
        if (p <= 0) continue;
        const cx = originX + (b.x + b.w * 0.5) * zoom;
        const cy = originY + (b.y + b.h * 0.5) * zoom;
        if (cx < -220 || cy < -220 || cx > (cssW || 1200) + 220 || cy > (cssH || 900) + 220) continue;
        ranked.push({ p, n, cx, cy, rad: Math.max(90, Math.min(185, Math.max(b.w, b.h) * 0.82 * zoom)) });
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
      const nextDpr = Math.min(root.devicePixelRatio || 1, 2);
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
      if (destroyed || theme === 'off' || !hasRenderer || document.hidden || !canvas.isConnected) return false;
      if (typeof surface.closest === 'function' && surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden')) return false;
      return cssW > 8 && cssH > 8;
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
      gl.uniform1f(glState.uLight, themeCache.light ? 1.0 : 0.0);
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
      const light = themeCache.light;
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
          const cr = Math.min(255, Math.round(((curPri[0] * (1 - mixS) + curSec[0] * mixS) * (light ? 0.72 : 1) * brGain) * 255));
          const cg = Math.min(255, Math.round(((curPri[1] * (1 - mixS) + curSec[1] * mixS) * (light ? 0.72 : 1) * brGain) * 255));
          const cb = Math.min(255, Math.round(((curPri[2] * (1 - mixS) + curSec[2] * mixS) * (light ? 0.72 : 1) * brGain) * 255));
          const baseAlpha = light ? (0.14 + 0.32 * v) : (0.18 + 0.46 * v);
          const alpha = Math.max(0.03, Math.min(1, baseAlpha * curBright)).toFixed(2);
          const colCss = `rgba(${cr},${cg},${cb},${alpha})`;
          if (texture === 'strokes' || !activeAtlas?.spans) {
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
        drawFrame();
        schedule();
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
      } else {
        refreshTheme();
        resize();
        drawFrame();
        schedule();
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
        drawFrame();
        schedule();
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
        if (theme !== 'off') drawFrame();
      });
      mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class', 'style'] });
    }
    const onVis = () => {
      if (document.hidden) stopLoop();
      else {
        refreshTheme();
        resize();
        schedule();
        hydrateFromServerPrefs(false);
      }
    };
    const onFocus = () => {
      if (!document.hidden) hydrateFromServerPrefs(false);
    };
    document.addEventListener('visibilitychange', onVis);
    if (typeof root.addEventListener === 'function') root.addEventListener('focus', onFocus);

    let subtabMo = null;
    const subtabPanel = typeof surface.closest === 'function' ? surface.closest('.subtab-panel') : null;
    if (subtabPanel && typeof root.MutationObserver === 'function') {
      subtabMo = new root.MutationObserver(() => {
        if (subtabPanel.classList.contains('active')) {
          resize();
          schedule();
        } else {
          stopLoop();
        }
      });
      subtabMo.observe(subtabPanel, { attributes: true, attributeFilter: ['class'] });
    }

    refreshTheme();
    bindSettingsControls();
    applyThemeVisuals(true);
    resize();
    schedule();
    hydrateFromServerPrefs(true);

    const api = {
      syncGraph({ orientation: orient, zoom: z, nodes, pos }) {
        zoom = Math.max(0.65, Math.min(2.0, Number(z) || 1));
        targetWindAng = orient === 'LR' ? 0.24 : 0.62;
        activeGraphData = { nodes: nodes || [], pos: pos || null };
        const hasRunning = Boolean(nodes && nodes.some((n) => n.bucket === 'running'));
        const allDone = Boolean(nodes && nodes.length > 0 && nodes.every((n) => n.bucket === 'ok' || isGhostBucket(n.bucket)));
        calmTarget = hasRunning ? 0.08 : (allDone ? 0.82 : 0.35);
        syncOriginAndNodes();
        if (theme !== 'off') {
          if (cssW < 8 || cssH < 8) resize();
          drawFrame();
          schedule();
        }
      },
      syncViewport(nextZoom) {
        if (typeof nextZoom === 'number' && nextZoom > 0) zoom = nextZoom;
        syncOriginAndNodes();
        if (theme !== 'off' && prefersReducedMotion()) drawFrame();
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
      setTexture,
      getTexture: () => texture,
      setBrightness,
      getBrightness: () => Math.round(tgtBright * 100),
      hydrateFromServerPrefs,
      destroy() {
        destroyed = true;
        stopLoop();
        ro?.disconnect();
        mo?.disconnect();
        subtabMo?.disconnect();
        try { bc?.close(); } catch (_) {}
        try { texBc?.close(); } catch (_) {}
        document.removeEventListener('visibilitychange', onVis);
        if (typeof root.removeEventListener === 'function') root.removeEventListener('focus', onFocus);
        canvas.remove();
      },
    };
    N.livingGrid = api;
    return api;
  }


  G.createLivingAsciiGrid = createLivingAsciiGrid;
})(window);
