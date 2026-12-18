(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    HAS_CANVAS, LA_CHANNEL_NAME, LA_STORAGE_KEY,
    LA_TEX_CHANNEL_NAME, LA_TEX_STORAGE_KEY, LA_THEME_ALIASES, getPlasmaBrightnessFactor,
    gyroSchedule, isLightMode, isLowPowerMode, isPlanDetailOpen, isUiPaused,
    normalizeGraphBgTexture, normalizeGraphBgTheme, prefersReducedMotion, setLowPowerMode,
    subscribeDetail, visibilityApi, getLivingAsciiAtlas, resolveElementSpectrum, resolveThemeRgb,
    syncTextureButtons, syncBackdropSettingsButtons, bindBackdropPrefControls,
    startBackdropTiltSensor, sampleBackdropNodes, BACKDROP_NODE_PRIO, BACKDROP_MAX_SYNC_NODES,
    createGlProgram, drawBackdropCanvas2D, resetStrokeBins,
  } = G;

  const LA_VERT_SRC = `
    attribute vec2 aPos;
    void main() {
      gl_Position = vec4(aPos, 0.0, 1.0);
    }
  `;

  const LA_HP_HEADER_GLSL = `
    #ifdef GL_FRAGMENT_PRECISION_HIGH
    #define HP highp
    #else
    #define HP mediump
    #endif
    precision mediump float;
  `;

  const LA_FIELD_UNIFORMS_GLSL = `
    uniform HP vec2 uRes;
    uniform HP vec2 uOrigin;
    uniform vec2 uWind;
    uniform float uDpr;
    uniform float uZoom;
    uniform HP float uTime;
    uniform float uLight;
    uniform float uCalm;
    uniform vec3 uBaseBg;
    uniform vec3 uOkHue;
    uniform vec3 uPriCol;
    uniform vec3 uSecCol;
    uniform vec3 uCoreCol;
    uniform HP vec4 uMouse;
    uniform float uMouseEnergy;
    uniform HP vec4 uPulse;
    uniform vec4 uSlosh;
    uniform vec4 uSloshMeta;
    uniform HP vec4 uNodes[12];
  `;

  const LA_NOISE_GLSL = `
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
  `;

  const LA_FIELD_BODY_GLSL = `
      HP vec2 q = worldCss / 460.0 - uSlosh.zw * 0.16;
      vec2 perpW = vec2(-uWind.y, uWind.x);
      HP vec2 rq = vec2(dot(q, uWind), dot(q, perpW));

      float speed = mix(0.155, 0.095, uCalm);
      HP float t = uTime * speed;
      float sub = fbm(rq * 1.95 - vec2(t * 1.25, 0.0)) * 2.0 - 1.0;
      float lean = 0.24 * sin(t * 1.85) + 0.09 * sin(t * 3.7 + 1.3);
      float gustWave = 0.5 + 0.5 * sin(TAU * 1.32 * rq.x - t * 5.2 + sub * 1.45);
      float gustTex = 0.46 + 0.88 * fbm2(rq * 3.15 - vec2(t * 1.9, -t * 0.22));
      float gust = smoothstep(0.22, 0.88, gustWave * gustTex);

      float wave = sin(TAU * (1.18 * rq.x + 0.34 * rq.y) - t * 4.9 + 2.05 * sub);
      float bend = clamp((0.58 * wave + 0.42 * sub + lean) * (0.94 + 0.58 * gust), -1.38, 1.38);
      float windAng = atan(uWind.y, uWind.x);
      float heading = windAng + bend;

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

      float mInf = 0.0;
      if (uMouseEnergy > 0.01) {
        HP vec2 dM = (screenCss - uMouse.xy) * (1.0 / 148.0);
        HP float md2 = dot(dM, dM);
        if (md2 < 4.7) {
          mInf = uMouseEnergy * exp(-float(md2));
          if (mInf > 0.01) {
            float velMag = length(uMouse.zw);
            vec2 pushDir = velMag > 0.25 ? normalize(uMouse.zw) : (md2 > 0.00005 ? normalize(vec2(dM)) : uWind);
            float pushAng = atan(pushDir.y, pushDir.x);
            heading += (mod(pushAng - heading + PI, TAU) - PI) * clamp(mInf * 0.88, 0.0, 0.88);
            gust = clamp(gust + mInf * 0.62, 0.0, 1.0);
          }
        }
      }

      float pulseBoost = 0.0;
      if (uPulse.w > 0.01) {
        HP vec2 dP = screenCss - uPulse.xy;
        HP float distP = length(dP);
        float dp = float(distP - uPulse.z) * (1.0 / 46.0);
        if (abs(dp) < 2.2) {
          float ring = exp(-(dp * dp)) * uPulse.w;
          vec2 radDir = distP > 1.0 ? vec2(dP / distP) : uWind;
          heading += (mod(atan(radDir.y, radDir.x) - heading + PI, TAU) - PI) * ring * 0.78;
          pulseBoost = ring * 0.72;
        }
      }

      float nodeEnergy = 0.0;
      vec3 nodeTint = vec3(0.0);
      float nodeTintW = 0.0;
      for (int i = 0; i < 12; i++) {
        HP vec4 nd = uNodes[i];
        if (nd.z <= 0.5) break;
        HP vec2 ndv = (screenCss - nd.xy) / nd.z;
        HP float nd2 = dot(ndv, ndv);
        if (nd2 > 3.7) continue;
        float fall = exp(-float(nd2));
        float kind = nd.w;
        if (kind > 1.5) {
          float distN = sqrt(float(nd2)) * float(nd.z);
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

      vec2 dir = vec2(cos(heading), sin(heading));
      vec2 nrm = vec2(-dir.y, dir.x);
      vec2 advQ = q - uWind * (0.095 * gust + 0.042 * wave) - dir * (0.055 * gust);
      float clumpMacro = fbm(vec2(rq.x * 1.55 - t * 0.34, rq.y * 2.75 + sub * 0.38));
      vec2 fiberUv = vec2(dot(advQ, dir) * 1.65, dot(advQ, nrm) * 5.6);
      float tuftMicro = fbm2(fiberUv + vec2(sub * 0.85, -t * 0.52));
      float terrain = smoothstep(0.16, 0.88, mix(clumpMacro, tuftMicro, 0.54));

      float sunAz = 2.25 + 0.68 * sin(t * 1.1) + 0.16 * sin(t * 2.2 + 1.3);
      float sunEl = 0.78 + 0.22 * sin(t * 1.1 + 2.1);
      vec3 sunDir = normalize(vec3(cos(sunAz), sin(sunAz), sunEl));
      float sunPool = smoothstep(0.26, 0.76, fbm2(rq * 1.28 + vec2(0.0, 5.1) - vec2(t * 0.62, 0.0)));
      vec3 T = normalize(vec3(dir, 0.54));
      vec3 H = normalize(sunDir + vec3(0.0, 0.0, 1.0));
      float th = dot(T, H);
      float glint = pow(sqrt(max(0.0, 1.0 - th * th)), 20.0) * (0.32 + 0.68 * sunPool) * (0.32 + 0.68 * gust);

      vec2 gMod = abs(mod(worldCss + 10.0, 20.0) - 10.0);
      float onLine = 1.0 - smoothstep(0.9, 3.4, min(gMod.x, gMod.y));
      float onCross = (1.0 - smoothstep(1.2, 4.0, gMod.x)) * (1.0 - smoothstep(1.2, 4.0, gMod.y));
      float gridCalm = 1.0 - 0.68 * clamp(gust + mInf + pulseBoost, 0.0, 1.0);
      float gridSignal = (onLine * 0.10 + onCross * 0.18) * gridCalm;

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

      float theta = mod(atan(-dir.y, dir.x), PI);
      float bin = mod(floor(theta / (PI / 8.0) + 0.5), 8.0);
      float conf = clamp(0.32 + 0.45 * terrain + 0.35 * gust + 0.30 * mInf + 0.25 * pulseBoost - onCross * gridCalm * 0.42, 0.0, 1.0);
      float idx;
      if (conf > 0.34 && fieldV > 0.08) {
        float wIdx = fieldV < 0.26 ? 0.0 : fieldV < 0.50 ? 1.0 : fieldV < 0.74 ? 2.0 : 3.0;
        idx = 10.0 + wIdx * 8.0 + bin;
      } else {
        idx = clamp(floor(pow(fieldV, 1.15) * 10.0), 0.0, 9.0);
      }

      vec3 hollowCol;
      vec3 midCol;
      vec3 crestCol;
      vec3 glintCol;
      if (uLight < 0.5) {
        hollowCol = mix(uBaseBg, uPriCol * 0.20, 0.46);
        midCol = mix(uBaseBg, mix(uPriCol, uSecCol, 0.14), 0.56);
        crestCol = mix(uPriCol, uSecCol, 0.26 + 0.18 * sunPool);
        glintCol = mix(uSecCol, uCoreCol, 0.58);
      } else {
        hollowCol = mix(uBaseBg, uPriCol, 0.06);
        midCol = mix(uPriCol * 0.78, uSecCol * 0.72, 0.16);
        crestCol = mix(uPriCol * 0.62, uSecCol * 0.58, 0.28);
        glintCol = mix(uPriCol, uSecCol, 0.52);
      }

      vec3 c = mix(hollowCol, midCol, smoothstep(0.05, 0.54, fieldV));
      c = mix(c, crestCol, smoothstep(0.46, 0.92, fieldV));
      c = mix(c, glintCol, clamp(glint * 0.74 + pulseBoost * 0.32 + mInf * 0.22 + mercuryCrest * 0.42, 0.0, 0.82));
      if (nodeTintW > 0.02) {
        vec3 nCol = nodeTint / max(nodeTintW, 0.001);
        c = mix(c, mix(c, nCol, 0.58), clamp(nodeTintW * 0.28, 0.0, 0.28));
      }
  `;

  const LA_FRAG_SRC = LA_HP_HEADER_GLSL + `
    uniform sampler2D uAtlas;
    uniform float uBrightness;
    uniform vec3 uAccent;
  ` + LA_FIELD_UNIFORMS_GLSL + LA_NOISE_GLSL + `
    float luma(vec3 c) {
      return dot(c, vec3(0.2126, 0.7152, 0.0722));
    }

    void main() {
      HP vec2 fragTopPx = vec2(gl_FragCoord.x, uRes.y - gl_FragCoord.y);
      float z = clamp(uZoom, 0.65, 2.0);
      float dotPx = max(1.0, floor(uDpr * (1.28 * z) + 0.42));
      vec2 cellPx = vec2(5.0, 7.0) * dotPx;
      HP vec2 originPx = uOrigin * uDpr;
      HP vec2 relPx = fragTopPx - originPx;
      HP vec2 cellId = floor(relPx / cellPx);
      vec2 localTop = fract(relPx / cellPx);
      vec2 local = vec2(localTop.x, 1.0 - localTop.y);
      HP vec2 cellCenterPx = (cellId + 0.5) * cellPx + originPx;
      HP vec2 screenCss = cellCenterPx / max(uDpr, 0.05);
      HP vec2 worldCss = (screenCss - uOrigin) / z;
      vec2 screenNorm = (fragTopPx / max(uRes, vec2(1.0))) - 0.5;
  ` + LA_FIELD_BODY_GLSL + `
      vec2 atl = texture2D(uAtlas, vec2((idx + local.x) / 42.0, local.y)).rg;
      float m = atl.r;
      float f = max(atl.g, 0.02);
      float br = clamp(uBrightness, 0.2, 2.0);
      float brHi = max(0.0, br - 1.0);
      float sceneMix = uLight < 0.5
        ? (br <= 1.0 ? (0.76 * br) : mix(0.76, 1.0, brHi))
        : clamp(0.45 * br, 0.09, 0.92);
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
      vec2 vg = (fragTopPx / max(uRes, vec2(1.0)) - 0.5) * vec2(1.12, 0.92);
      float vig = pow(clamp(dot(vg, vg) * 2.1, 0.0, 1.0), 1.6);
      col = mix(col, uBaseBg, vig * (uLight < 0.5 ? 0.42 : 0.26));
      gl_FragColor = vec4(clamp(col, 0.0, 1.0), 1.0);
    }
  `;

  // Pass 1 (2-pass cell-resolution shader): evaluates fbm + 12 uNodes once per 5x7 cell into a tiny cols x rows FBO.
  const LA_FIELD_FRAG_SRC = LA_HP_HEADER_GLSL + `
    uniform HP vec2 uCellGrid;
    uniform HP vec2 uCellBase;
  ` + LA_FIELD_UNIFORMS_GLSL + LA_NOISE_GLSL + `
    void main() {
      float z = clamp(uZoom, 0.65, 2.0);
      float dotPx = max(1.0, floor(uDpr * (1.28 * z) + 0.42));
      vec2 cellPx = vec2(5.0, 7.0) * dotPx;
      HP vec2 originPx = uOrigin * uDpr;
      HP vec2 localCellTop = vec2(floor(gl_FragCoord.x), uCellGrid.y - 1.0 - floor(gl_FragCoord.y));
      HP vec2 cellId = uCellBase + localCellTop;
      HP vec2 cellCenterPx = (cellId + 0.5) * cellPx + originPx;
      HP vec2 screenCss = cellCenterPx / max(uDpr, 0.05);
      HP vec2 worldCss = (screenCss - uOrigin) / z;
      vec2 screenNorm = (cellCenterPx / max(uRes, vec2(1.0))) - 0.5;
  ` + LA_FIELD_BODY_GLSL + `
      gl_FragColor = vec4(clamp(c, 0.0, 1.0), idx / 255.0);
    }
  `;

  // Pass 2 (2-pass cell-resolution shader): samples cell texture + 5x7 glyph atlas (2 texture fetches/px).
  const LA_BLIT_FRAG_SRC = `
    #ifdef GL_FRAGMENT_PRECISION_HIGH
    #define HP highp
    #else
    #define HP mediump
    #endif
    precision mediump float;
    uniform sampler2D uAtlas;
    uniform sampler2D uCellTex;
    uniform HP vec2 uRes;
    uniform HP vec2 uOrigin;
    uniform float uDpr;
    uniform float uZoom;
    uniform float uLight;
    uniform float uBrightness;
    uniform vec3 uBaseBg;
    uniform vec3 uCoreCol;
    uniform HP vec2 uCellGrid;
    uniform HP vec2 uCellBase;

    float luma(vec3 c) {
      return dot(c, vec3(0.2126, 0.7152, 0.0722));
    }

    void main() {
      HP vec2 fragTopPx = vec2(gl_FragCoord.x, uRes.y - gl_FragCoord.y);
      float z = clamp(uZoom, 0.65, 2.0);
      float dotPx = max(1.0, floor(uDpr * (1.28 * z) + 0.42));
      vec2 cellPx = vec2(5.0, 7.0) * dotPx;

      HP vec2 originPx = uOrigin * uDpr;
      HP vec2 relPx = fragTopPx - originPx;
      HP vec2 cellId = floor(relPx / cellPx);
      vec2 localTop = fract(relPx / cellPx);
      vec2 local = vec2(localTop.x, 1.0 - localTop.y);

      HP vec2 localCell = clamp(cellId - uCellBase, vec2(0.0), uCellGrid - 1.0);
      vec2 cellUv = vec2((localCell.x + 0.5) / uCellGrid.x, 1.0 - (localCell.y + 0.5) / uCellGrid.y);
      vec4 cell = texture2D(uCellTex, cellUv);
      vec3 c = cell.rgb;
      float idx = floor(cell.a * 255.0 + 0.5);

      vec2 atl = texture2D(uAtlas, vec2((idx + local.x) / 42.0, local.y)).rg;
      float m = atl.r;
      float f = max(atl.g, 0.02);

      float br = clamp(uBrightness, 0.2, 2.0);
      float brHi = max(0.0, br - 1.0);
      float sceneMix = uLight < 0.5
        ? (br <= 1.0 ? (0.76 * br) : mix(0.76, 1.0, brHi))
        : clamp(0.45 * br, 0.09, 0.92);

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
        float approxV = idx < 9.5 ? (idx / 9.0) : (0.17 + floor((idx - 10.0) / 8.0) * 0.23);
        vec3 paperTint = mix(uBaseBg, c, 0.16 * (1.0 - f * 0.45) * mix(1.0, 1.25, brHi));
        vec3 strokeInk = mix(uBaseBg, c, clamp((0.46 + 0.54 * approxV) * mix(1.0, 1.25, brHi), 0.0, 1.0));
        vec3 rawCell = m > 0.5 ? strokeInk : paperTint;
        col = mix(uBaseBg, rawCell, sceneMix);
      }

      vec2 vg = (fragTopPx / max(uRes, vec2(1.0)) - 0.5) * vec2(1.12, 0.92);
      float vig = pow(clamp(dot(vg, vg) * 2.1, 0.0, 1.0), 1.6);
      col = mix(col, uBaseBg, vig * (uLight < 0.5 ? 0.42 : 0.26));

      gl_FragColor = vec4(clamp(col, 0.0, 1.0), 1.0);
    }
  `;

  const SOFTWARE_GL_RE = /swiftshader|llvmpipe|software|basic render|lavapipe|softpipe/i;
  const perfNow = () => (typeof performance !== 'undefined' && typeof performance.now === 'function' ? performance.now() : Date.now());

  function createLivingAsciiGrid(viewport, svg, createOpts = {}) {
    const noop = {
      syncGraph() {}, syncViewport() {}, onPointerMove() {}, onPointerLeave() {},
      emitPulse() {}, injectSlosh() {}, setGravityTarget() {}, recalibrateTilt() {},
      resize() {}, releaseNow() {}, setTheme() {}, getTheme: () => 'off',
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
    let canvas = null;
    let needsCanvasSwap = false;
    let releasingGl = false;
    const boundPrefListeners = [];
    const clearStrokeBins = () => {
      if (typeof resetStrokeBins === 'function') resetStrokeBins(strokeBins);
      else for (let i = 0; i < strokeBins.length; i++) if (strokeBins[i].length) strokeBins[i] = [];
    };

    function createCanvasEl() {
      const cv = document.createElement('canvas');
      cv.className = 'living-grid-canvas';
      cv.setAttribute('aria-hidden', 'true');
      cv.style.display = 'none';
      cv.addEventListener?.('webglcontextlost', onCtxLost);
      cv.addEventListener?.('webglcontextrestored', onCtxRestored);
      return cv;
    }

    function unmountCanvas(cv) {
      if (!cv) return;
      cv.removeEventListener?.('webglcontextlost', onCtxLost);
      cv.removeEventListener?.('webglcontextrestored', onCtxRestored);
      try { if (cv.width !== 0) cv.width = 0; if (cv.height !== 0) cv.height = 0; } catch (_) {}
      if (typeof cv.remove === 'function') cv.remove();
      else cv.parentNode?.removeChild?.(cv);
    }

    function swapCanvas() {
      const prev = canvas;
      const next = createCanvasEl();
      if (prev?.parentNode?.insertBefore) prev.parentNode.insertBefore(next, prev);
      else surface.insertBefore(next, surface.firstChild || null);
      canvas = next;
      needsCanvasSwap = false;
      unmountCanvas(prev);
      return next;
    }

    canvas = createCanvasEl();
    surface.insertBefore(canvas, surface.firstChild || null);

    let activeAtlas = null;
    let uploadedTexture = '';
    let gl = null;
    let glState = null;
    let ctx2d = null;
    let hasRenderer = false;
    let rendererTried = false;
    let destroyed = false;
    let rafId = 0;
    let rafTimer = 0;
    let hiddenReleaseTimer = 0;
    let surfaceInViewport = true;
    const HIDDEN_RELEASE_MS = 4000;
    const OCCLUDED_RELEASE_MS = 2000;
    const MODAL_RELEASE_MS = 300;
    const IDLE_SETTLE_MS = 8000;
    let simTime = 4.2;
    let lastTs = 0;
    let lastDrawTs = 0;
    let lastActivityTs = perfNow();
    let drawCount = 0;
    let lastTargetFps = 20;
    let drawDirty = true;
    let originDirty = true;
    let nodesDirty = true;
    let boxDirty = true;
    let cachedSvgBaseDirty = true;
    let cachedBox = { w: 0, h: 0, cw: -1, ch: -1 };
    let softwareGlDetected = false;
    let pixelCapScale = 1;
    let drawMsEma = 0;
    let drawSampleCount = 0;
    let governorTier = 0;
    let governorPaused = false;
    let idlePaused = false;
    let fromTimer = false;
    let imgCache = null;
    let cssW = 0;
    let cssH = 0;
    let surfLeft = 0;
    let surfTop = 0;
    let svgBaseX = 0;
    let svgBaseY = 52;
    let hasSvgBase = false;
    let dpr = 0.72;
    const markActivity = () => {
      lastActivityTs = perfNow();
      idlePaused = false;
      if (governorTier >= 2) drawDirty = true;
    };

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

    const MAX_SYNC_NODES = BACKDROP_MAX_SYNC_NODES;
    const nodeUniform = new Float32Array(12 * 4);
    const NODE_PRIO = BACKDROP_NODE_PRIO;
    const rankedScratch = [];
    const lut2d = new Array(16);
    const strokeBins = Array.from({ length: 16 }, () => []);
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
      if (destroyed || theme === 'off' || isUiPaused() || prefersReducedMotion() || sensorCleanup || !isCoarsePointer()) return;
      sensorCleanup = startBackdropTiltSensor(applyGravitySample, (mode, live, clearCleanup) => {
        sensorMode = mode;
        liveSensorOn = live;
        if (clearCleanup) sensorCleanup = null;
      });
    }

    function destroyGlHandles(ctx, st) {
      if (!ctx) return;
      if (canvas) canvas._laReleased = true;
      needsCanvasSwap = true;
      releasingGl = true;
      try {
        if (st?.tex) ctx.deleteTexture?.(st.tex);
        if (st?.cellTex) ctx.deleteTexture?.(st.cellTex);
        if (st?.fbo) ctx.deleteFramebuffer?.(st.fbo);
        if (st?.buf) ctx.deleteBuffer?.(st.buf);
        if (st?.prog) ctx.deleteProgram?.(st.prog);
        if (st?.fieldProg) ctx.deleteProgram?.(st.fieldProg);
        if (st?.blitProg) ctx.deleteProgram?.(st.blitProg);
        ctx.getExtension?.('WEBGL_lose_context')?.loseContext?.();
      } catch (_) {
      } finally {
        releasingGl = false;
      }
    }

    function releaseGlResources() {
      const curGl = gl;
      const curState = glState;
      gl = null;
      glState = null;
      uploadedTexture = '';
      destroyGlHandles(curGl, curState);
    }

    function initWebGL() {
      if (softwareGlDetected) return false;
      let ctx = null;
      let prog = null;
      let fieldProg = null;
      let blitProg = null;
      let buf = null;
      let tex = null;
      let cellTex = null;
      let fbo = null;
      try {
        if (!canvas) return false;
        const opts = { alpha: false, antialias: false, depth: false, stencil: false, powerPreference: 'low-power', preserveDrawingBuffer: false };
        ctx = canvas.getContext('webgl', opts) || canvas.getContext('experimental-webgl', opts);
        if (!ctx) return false;

        let isSoftwareGl = false;
        try {
          const dbg = typeof ctx.getExtension === 'function' ? ctx.getExtension('WEBGL_debug_renderer_info') : null;
          const rendererEnum = dbg && dbg.UNMASKED_RENDERER_WEBGL ? dbg.UNMASKED_RENDERER_WEBGL : 0x9246;
          const rawRenderer = (dbg && typeof ctx.getParameter === 'function')
            ? String(ctx.getParameter(rendererEnum) || '')
            : (typeof ctx.getParameter === 'function' && typeof ctx.RENDERER === 'number'
              ? String(ctx.getParameter(ctx.RENDERER) || '')
              : '');
          if (SOFTWARE_GL_RE.test(rawRenderer)) isSoftwareGl = true;
        } catch (_) {}
        if (isSoftwareGl) {
          softwareGlDetected = true;
          setLowPowerMode?.(true);
          releasingGl = true;
          try { ctx.getExtension?.('WEBGL_lose_context')?.loseContext?.(); } catch (_) {}
          releasingGl = false;
          needsCanvasSwap = true;
          return false;
        }

        buf = ctx.createBuffer();
        ctx.bindBuffer(ctx.ARRAY_BUFFER, buf);
        ctx.bufferData(ctx.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), ctx.STATIC_DRAW);

        tex = ctx.createTexture();
        ctx.activeTexture(ctx.TEXTURE0);
        ctx.bindTexture(ctx.TEXTURE_2D, tex);
        ctx.pixelStorei(ctx.UNPACK_ALIGNMENT, 1);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MIN_FILTER, ctx.NEAREST);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MAG_FILTER, ctx.NEAREST);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_S, ctx.CLAMP_TO_EDGE);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_T, ctx.CLAMP_TO_EDGE);
        const atlas = ensureAtlas();
        ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, atlas.width, atlas.height, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, atlas.data);
        uploadedTexture = atlas.texture;

        // Try 2-pass cell-resolution FBO pipeline (falls back to single-pass if FBO unsupported/mocked).
        const canFbo = Boolean(
          typeof ctx.createFramebuffer === 'function'
          && typeof ctx.bindFramebuffer === 'function'
          && typeof ctx.framebufferTexture2D === 'function'
          && typeof ctx.checkFramebufferStatus === 'function'
          && typeof ctx.deleteFramebuffer === 'function'
          && ctx.FRAMEBUFFER && ctx.COLOR_ATTACHMENT0 && ctx.FRAMEBUFFER_COMPLETE
        );
        let twoPass = false;
        if (canFbo) {
          fieldProg = createGlProgram(ctx, LA_VERT_SRC, LA_FIELD_FRAG_SRC);
          blitProg = createGlProgram(ctx, LA_VERT_SRC, LA_BLIT_FRAG_SRC);
          if (fieldProg && blitProg) {
            fbo = ctx.createFramebuffer();
            cellTex = ctx.createTexture();
            ctx.activeTexture(ctx.TEXTURE1 || ctx.TEXTURE0);
            ctx.bindTexture(ctx.TEXTURE_2D, cellTex);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MIN_FILTER, ctx.NEAREST);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MAG_FILTER, ctx.NEAREST);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_S, ctx.CLAMP_TO_EDGE);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_T, ctx.CLAMP_TO_EDGE);
            ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, 1, 1, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, null);
            ctx.bindFramebuffer(ctx.FRAMEBUFFER, fbo);
            ctx.framebufferTexture2D(ctx.FRAMEBUFFER, ctx.COLOR_ATTACHMENT0, ctx.TEXTURE_2D, cellTex, 0);
            twoPass = ctx.checkFramebufferStatus(ctx.FRAMEBUFFER) === ctx.FRAMEBUFFER_COMPLETE;
            ctx.bindFramebuffer(ctx.FRAMEBUFFER, null);
            ctx.activeTexture(ctx.TEXTURE0);
          }
          if (!twoPass) {
            if (cellTex) ctx.deleteTexture?.(cellTex);
            if (fbo) ctx.deleteFramebuffer?.(fbo);
            if (fieldProg) ctx.deleteProgram?.(fieldProg);
            if (blitProg) ctx.deleteProgram?.(blitProg);
            cellTex = null; fbo = null; fieldProg = null; blitProg = null;
          }
        }

        if (twoPass) {
          const aPosF = ctx.getAttribLocation(fieldProg, 'aPos');
          const aPosB = ctx.getAttribLocation(blitProg, 'aPos');
          ctx.enableVertexAttribArray(aPosF);
          ctx.vertexAttribPointer(aPosF, 2, ctx.FLOAT, false, 0, 0);
          if (aPosB !== aPosF && aPosB >= 0) {
            ctx.enableVertexAttribArray(aPosB);
            ctx.vertexAttribPointer(aPosB, 2, ctx.FLOAT, false, 0, 0);
          }
          const uf = (name) => ctx.getUniformLocation(fieldProg, name);
          const ub = (name) => ctx.getUniformLocation(blitProg, name);
          gl = ctx;
          glState = {
            twoPass: true, fieldProg, blitProg, fbo, cellTex, buf, tex,
            cellCols: 0, cellRows: 0, aPosF, aPosB,
            ufRes: uf('uRes'), ufOrigin: uf('uOrigin'), ufWind: uf('uWind'),
            ufDpr: uf('uDpr'), ufZoom: uf('uZoom'), ufTime: uf('uTime'),
            ufLight: uf('uLight'), ufCalm: uf('uCalm'), ufBaseBg: uf('uBaseBg'),
            ufOkHue: uf('uOkHue'), ufPriCol: uf('uPriCol'), ufSecCol: uf('uSecCol'), ufCoreCol: uf('uCoreCol'),
            ufMouse: uf('uMouse'), ufMouseEnergy: uf('uMouseEnergy'), ufPulse: uf('uPulse'),
            ufSlosh: uf('uSlosh'), ufSloshMeta: uf('uSloshMeta'), ufNodes: uf('uNodes'),
            ufCellGrid: uf('uCellGrid'), ufCellBase: uf('uCellBase'),
            ubAtlas: ub('uAtlas'), ubCellTex: ub('uCellTex'), ubRes: ub('uRes'), ubOrigin: ub('uOrigin'),
            ubDpr: ub('uDpr'), ubZoom: ub('uZoom'), ubLight: ub('uLight'), ubBrightness: ub('uBrightness'),
            ubBaseBg: ub('uBaseBg'), ubCoreCol: ub('uCoreCol'), ubCellGrid: ub('uCellGrid'), ubCellBase: ub('uCellBase'),
          };
          return true;
        }

        prog = createGlProgram(ctx, LA_VERT_SRC, LA_FRAG_SRC);
        if (!prog) throw new Error('gl program');
        const aPos = ctx.getAttribLocation(prog, 'aPos');
        ctx.enableVertexAttribArray(aPos);
        ctx.vertexAttribPointer(aPos, 2, ctx.FLOAT, false, 0, 0);

        const u = (name) => ctx.getUniformLocation(prog, name);
        gl = ctx;
        glState = {
          twoPass: false, prog, buf, tex, aPos,
          uAtlas: u('uAtlas'), uRes: u('uRes'), uOrigin: u('uOrigin'), uWind: u('uWind'),
          uDpr: u('uDpr'), uZoom: u('uZoom'), uTime: u('uTime'),
          uLight: u('uLight'), uCalm: u('uCalm'), uBrightness: u('uBrightness'), uBaseBg: u('uBaseBg'), uAccent: u('uAccent'),
          uOkHue: u('uOkHue'), uPriCol: u('uPriCol'), uSecCol: u('uSecCol'), uCoreCol: u('uCoreCol'),
          uMouse: u('uMouse'), uMouseEnergy: u('uMouseEnergy'), uPulse: u('uPulse'),
          uSlosh: u('uSlosh'), uSloshMeta: u('uSloshMeta'), uNodes: u('uNodes'),
        };
        return true;
      } catch (_) {
        destroyGlHandles(ctx, { tex, cellTex, fbo, buf, prog, fieldProg, blitProg });
        gl = null;
        glState = null;
        uploadedTexture = '';
        return false;
      }
    }

    function initCanvas2D() {
      if (gl || destroyed) return false;
      try {
        if (needsCanvasSwap) swapCanvas();
        if (!canvas) return false;
        ctx2d = canvas.getContext('2d', { alpha: false });
        return Boolean(ctx2d);
      } catch (_) {
        ctx2d = null;
        return false;
      }
    }

    function ensureAtlas() {
      return activeAtlas || (activeAtlas = getLivingAsciiAtlas(texture));
    }

    function uploadAtlas() {
      const atlas = ensureAtlas();
      if (gl && glState?.tex && uploadedTexture !== atlas.texture) {
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, atlas.width, atlas.height, 0, gl.RGBA, gl.UNSIGNED_BYTE, atlas.data);
        uploadedTexture = atlas.texture;
      }
      return atlas;
    }

    function ensureRenderer() {
      if (hasRenderer) {
        uploadAtlas();
        return true;
      }
      if (rendererTried || destroyed || theme === 'off' || isUiPaused() || !isSurfaceDomVisible(true)) return false;
      rendererTried = true;
      if (!canvas || needsCanvasSwap) swapCanvas();
      ensureAtlas();
      hasRenderer = initWebGL() || initCanvas2D();
      if (!hasRenderer && needsCanvasSwap && !destroyed) swapCanvas();
      return hasRenderer;
    }

    function softReleaseBackingStore() {
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      imgCache = null;
      clearStrokeBins();
      if (gl && glState?.twoPass && glState.cellTex) {
        try {
          gl.activeTexture(gl.TEXTURE1 || gl.TEXTURE0);
          gl.bindTexture(gl.TEXTURE_2D, glState.cellTex);
          gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, 1, 1, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
          gl.activeTexture(gl.TEXTURE0);
          glState.cellCols = 0;
          glState.cellRows = 0;
        } catch (_) {}
      }
      if (canvas && (canvas.width !== 0 || canvas.height !== 0)) {
        canvas.width = 0;
        canvas.height = 0;
      }
      if (canvas) canvas.style.display = 'none';
      cssW = 0;
      cssH = 0;
      boxDirty = true;
      cachedBox.cw = -1;
      cachedBox.ch = -1;
      drawDirty = true;
    }

    function releaseBackingStore() {
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      const hadCtx = Boolean(gl || ctx2d || hasRenderer);
      releaseGlResources();
      ctx2d = null;
      hasRenderer = false;
      rendererTried = false;
      if (hadCtx) needsCanvasSwap = true;
      activeAtlas = null;
      imgCache = null;
      clearStrokeBins();
      if (canvas && (canvas.width !== 0 || canvas.height !== 0)) {
        canvas.width = 0;
        canvas.height = 0;
      }
      cssW = 0;
      cssH = 0;
      boxDirty = true;
      cachedBox.cw = -1;
      cachedBox.ch = -1;
    }

    function releaseNow() {
      stopLoop();
      stopTiltSensor();
      releaseBackingStore();
      if (canvas) canvas.style.display = 'none';
    }

    function backdropPixelBudget(w, h) {
      const base = (isCoarsePointer() || Math.max(w, h) <= 920 || softwareGlDetected || isLowPowerMode?.())
        ? MAX_BACKDROP_PIXELS_MOBILE
        : MAX_BACKDROP_PIXELS_DESKTOP;
      return Math.max(40000, Math.round(base * pixelCapScale));
    }

    function computeRenderScale(w, h) {
      const area = Math.max(1, w * h);
      const budgetScale = Math.sqrt(backdropPixelBudget(w, h) / area);
      return Math.min(NATIVE_GLYPH_SCALE, budgetScale);
    }

    function measureOriginBase(force = false) {
      if (!force && !cachedSvgBaseDirty && hasSvgBase) return;
      if (boxDirty || cachedBox.cw < 0) measureSurfaceBox(true);
      if (svg && typeof svg.getBoundingClientRect === 'function' && !svg.classList.contains('hidden')) {
        const vr = svg.getBoundingClientRect();
        svgBaseX = (vr.left - surfLeft) + (viewport.scrollLeft || 0);
        svgBaseY = (vr.top - surfTop) + (viewport.scrollTop || 0);
        hasSvgBase = true;
        cachedSvgBaseDirty = false;
      } else {
        svgBaseX = 0;
        svgBaseY = 52;
        hasSvgBase = false;
      }
    }

    function syncOriginAndNodes() {
      if (!originDirty && !nodesDirty) return;
      if (originDirty) {
        if (!hasSvgBase || cachedSvgBaseDirty) measureOriginBase(false);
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

    function measureSurfaceBox(force = false) {
      const cw = surface.clientWidth || 0;
      const ch = surface.clientHeight || 0;
      if (!force && !boxDirty && cw === cachedBox.cw && ch === cachedBox.ch && cachedBox.w >= 8 && cachedBox.h >= 8) {
        return { w: cachedBox.w, h: cachedBox.h };
      }
      const r = surface.getBoundingClientRect();
      surfLeft = r.left || 0;
      surfTop = r.top || 0;
      const w = Math.floor(r.width || cw || 0);
      const h = Math.floor(r.height || ch || 0);
      cachedBox = { w, h, cw, ch };
      if (w >= 8 && h >= 8) boxDirty = false;
      return { w, h };
    }

    function isSurfaceDomVisible(remeasure = false) {
      if (destroyed || theme === 'off' || !surfaceInViewport || isUiPaused() || surface.isConnected === false || viewport.isConnected === false || !canvas?.isConnected) return false;
      if (viewport.hidden || surface.hidden || viewport.classList?.contains?.('hidden') || surface.classList?.contains?.('hidden')) return false;
      if (isPlanDetailOpen() && (typeof surface.closest !== 'function' || !surface.closest('#plan-detail, #sw-outcome, #confirm-dialog, #replay, dialog[open]'))) return false;
      if (typeof surface.closest === 'function' && surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]')) return false;
      if (typeof viewport.closest === 'function' && viewport.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]')) return false;
      if (remeasure || cssW < 8 || cssH < 8) {
        const box = measureSurfaceBox(false);
        return box.w >= 8 && box.h >= 8;
      }
      return true;
    }

    function resize() {
      if (destroyed) return;
      if (theme === 'off') {
        releaseBackingStore();
        return;
      }
      const { w, h } = measureSurfaceBox(false);
      if (w < 8 || h < 8) {
        releaseBackingStore();
        return;
      }
      if (isUiPaused() || !isSurfaceDomVisible(false)) return;
      if (!hasRenderer) {
        if (!ensureRenderer()) {
          releaseBackingStore();
          return;
        }
        applyThemeVisuals(false);
        tryStartMobileTiltSensor();
      }
      if (canvas && canvas.style.display === 'none') canvas.style.display = '';
      const budget = backdropPixelBudget(w, h);
      const nextScale = computeRenderScale(w, h);
      let pw = Math.max(1, Math.round(w * nextScale));
      let ph = Math.max(1, Math.round(h * nextScale));
      if (pw * ph > budget) {
        pw = Math.max(1, Math.floor(w * nextScale));
        ph = Math.max(1, Math.floor(h * nextScale));
      }
      if (w !== cssW || h !== cssH || Math.abs(nextScale - dpr) > 0.002 || canvas.width !== pw || canvas.height !== ph) {
        cssW = w;
        cssH = h;
        dpr = nextScale;
        canvas.width = pw;
        canvas.height = ph;
        if (gl) gl.viewport(0, 0, pw, ph);
        cachedSvgBaseDirty = true;
        markActivity();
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
      return Boolean(hasRenderer && isSurfaceDomVisible(false) && cssW >= 8 && cssH >= 8);
    }

    function drawWebGL() {
      if (!gl || !glState || theme === 'off' || canvas.width < 1 || canvas.height < 1) return;
      syncOriginAndNodes();
      const bg = themeCache.baseBg;
      const ac = themeCache.accent;
      const ok = themeCache.okHue;
      if (glState.twoPass && glState.fbo && glState.cellTex) {
        const z = Math.max(0.65, Math.min(2.0, zoom));
        const dotPx = Math.max(1, Math.floor(dpr * (1.28 * z) + 0.42));
        const cellW = 5 * dotPx;
        const cellH = 7 * dotPx;
        const cellCols = Math.max(1, Math.ceil(canvas.width / cellW) + 2);
        const cellRows = Math.max(1, Math.ceil(canvas.height / cellH) + 2);
        const cellBaseX = Math.floor((-originX * dpr) / cellW);
        const cellBaseY = Math.floor((-originY * dpr) / cellH);
        if (glState.cellCols !== cellCols || glState.cellRows !== cellRows) {
          glState.cellCols = cellCols;
          glState.cellRows = cellRows;
          gl.activeTexture(gl.TEXTURE1 || gl.TEXTURE0);
          gl.bindTexture(gl.TEXTURE_2D, glState.cellTex);
          gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, cellCols, cellRows, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
        }
        // Pass 1: evaluate field math + 12 nodes once per cell into FBO.
        gl.bindFramebuffer(gl.FRAMEBUFFER, glState.fbo);
        gl.viewport(0, 0, cellCols, cellRows);
        gl.useProgram(glState.fieldProg);
        gl.uniform2f(glState.ufRes, canvas.width, canvas.height);
        gl.uniform2f(glState.ufOrigin, originX, originY);
        gl.uniform2f(glState.ufWind, Math.cos(curWindAng), Math.sin(curWindAng));
        gl.uniform1f(glState.ufDpr, dpr);
        gl.uniform1f(glState.ufZoom, zoom);
        gl.uniform1f(glState.ufTime, simTime);
        gl.uniform1f(glState.ufLight, themeCache.light ? 1.0 : 0.0);
        gl.uniform1f(glState.ufCalm, calmCur);
        gl.uniform3f(glState.ufBaseBg, bg[0], bg[1], bg[2]);
        gl.uniform3f(glState.ufOkHue, ok[0], ok[1], ok[2]);
        gl.uniform3f(glState.ufPriCol, curPri[0], curPri[1], curPri[2]);
        gl.uniform3f(glState.ufSecCol, curSec[0], curSec[1], curSec[2]);
        gl.uniform3f(glState.ufCoreCol, curCore[0], curCore[1], curCore[2]);
        gl.uniform4f(glState.ufMouse, mouseX, mouseY, mouseVx, mouseVy);
        gl.uniform1f(glState.ufMouseEnergy, mouseEnergy);
        gl.uniform4f(glState.ufPulse, pulseX, pulseY, pulseR, pulseStrength);
        gl.uniform4f(glState.ufSlosh, sloshX, sloshY, sloshAdvX, sloshAdvY);
        gl.uniform4f(glState.ufSloshMeta, sloshSpeed, sloshSplash, sloshWavePhase, Math.min(1, sloshSpeed * 0.45 + sloshSplash));
        gl.uniform4fv(glState.ufNodes, nodeUniform);
        gl.uniform2f(glState.ufCellGrid, cellCols, cellRows);
        gl.uniform2f(glState.ufCellBase, cellBaseX, cellBaseY);
        gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);

        // Pass 2: sample cell texture + 5x7 glyph atlas to full backing canvas.
        gl.bindFramebuffer(gl.FRAMEBUFFER, null);
        gl.viewport(0, 0, canvas.width, canvas.height);
        gl.useProgram(glState.blitProg);
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.uniform1i(glState.ubAtlas, 0);
        gl.activeTexture(gl.TEXTURE1 || gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.cellTex);
        gl.uniform1i(glState.ubCellTex, 1);
        gl.uniform2f(glState.ubRes, canvas.width, canvas.height);
        gl.uniform2f(glState.ubOrigin, originX, originY);
        gl.uniform1f(glState.ubDpr, dpr);
        gl.uniform1f(glState.ubZoom, zoom);
        gl.uniform1f(glState.ubLight, themeCache.light ? 1.0 : 0.0);
        gl.uniform1f(glState.ubBrightness, curBright);
        gl.uniform3f(glState.ubBaseBg, bg[0], bg[1], bg[2]);
        gl.uniform3f(glState.ubCoreCol, curCore[0], curCore[1], curCore[2]);
        gl.uniform2f(glState.ubCellGrid, cellCols, cellRows);
        gl.uniform2f(glState.ubCellBase, cellBaseX, cellBaseY);
        gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
        gl.activeTexture(gl.TEXTURE0);
      } else {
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
      }
      drawCount += 1;
      drawDirty = false;
    }

    function drawCanvas2D() {
      if (!ctx2d || cssW < 8 || cssH < 8 || theme === 'off' || canvas.width < 1 || canvas.height < 1) return;
      syncOriginAndNodes();
      const stateArg = {
        baseBg: themeCache.baseBg, light: themeCache.light,
        cssW, cssH, backingW: canvas.width, backingH: canvas.height,
        dpr, zoom, curWindAng, simTime, curBright, curPri, curSec,
        lut2d, strokeBins, imgCache, originX, originY,
        sloshX, sloshY, sloshAdvX, sloshAdvY, sloshWavePhase, sloshSpeed, sloshSplash,
        mouseX, mouseY, mouseEnergy, texture, activeAtlas: ensureAtlas(),
      };
      drawBackdropCanvas2D(ctx2d, stateArg);
      imgCache = stateArg.imgCache || imgCache;
      drawCount += 1;
      drawDirty = false;
    }

    function recordDrawTimingAndGovern(drawMs) {
      drawSampleCount += 1;
      drawMsEma = drawSampleCount === 1 ? drawMs : (drawMsEma * 0.75 + drawMs * 0.25);
      if (drawSampleCount < 2) return;
      if (drawMsEma > 25 && governorTier < 2) {
        governorTier = 2;
        pixelCapScale = Math.min(pixelCapScale, 0.25);
        governorPaused = true;
        setLowPowerMode?.(true);
        stopLoop();
        resize();
      } else if (drawMsEma > 12 && governorTier < 1) {
        governorTier = 1;
        pixelCapScale = Math.min(pixelCapScale, 0.5);
        setLowPowerMode?.(true);
        resize();
      }
    }

    function drawFrame() {
      if (destroyed || theme === 'off' || !hasRenderer || cssW < 8 || cssH < 8) return;
      const t0 = perfNow();
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
      recordDrawTimingAndGovern(Math.max(0, perfNow() - t0));
    }

    function stopLoop() {
      if (rafId && typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(rafId);
      if (rafTimer && typeof root.clearTimeout === 'function') root.clearTimeout(rafTimer);
      rafId = 0;
      rafTimer = 0;
    }

    function pauseBackdrop(releaseDelayMs, softOnly = false) {
      stopLoop();
      stopTiltSensor();
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      clearStrokeBins();
      if (releaseDelayMs === 0) {
        if (softOnly) softReleaseBackingStore();
        else releaseBackingStore();
      } else if (releaseDelayMs > 0 && typeof root.setTimeout === 'function') {
        hiddenReleaseTimer = root.setTimeout(() => {
          hiddenReleaseTimer = 0;
          if (!destroyed && !isSurfaceVisible()) {
            if (softOnly) softReleaseBackingStore();
            else releaseBackingStore();
          }
        }, releaseDelayMs);
      }
    }

    function resumeBackdrop(hydrate) {
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      if (destroyed || theme === 'off' || isUiPaused() || !isSurfaceDomVisible(true)) return;
      if (!ensureRenderer()) return;
      markActivity();
      applyThemeVisuals(false);
      refreshTheme();
      resize();
      if (!isSurfaceVisible()) return;
      tryStartMobileTiltSensor();
      schedule();
      if (hydrate) hydrateFromServerPrefs(false);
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

    function isInteractiveNow() {
      const colDelta = Math.abs(tgtPri[0] - curPri[0]) + Math.abs(tgtPri[1] - curPri[1])
        + Math.abs(tgtPri[2] - curPri[2]) + Math.abs(tgtBright - curBright);
      return sloshSpeed > 0.06 || sloshSplash > 0.06 || mouseEnergy > 0.08
        || pulseStrength > 0.04 || colDelta > 0.015;
    }

    function targetFrameIntervalMs() {
      const interactive = isInteractiveNow();
      const lowPower = softwareGlDetected || Boolean(isLowPowerMode?.());
      if (!gl) {
        if (lowPower) return 500; // <= 2 Hz in low-power/software-GPU 2D mode
        return interactive ? 60 : 100;
      }
      if (lowPower || governorTier >= 1) {
        return interactive ? 100 : 125; // <= 10 Hz cap in low-power / governor tier 1
      }
      if (interactive) return 33; // 30 FPS silky viscous response during flick / slosh / pulse / crossfade
      if (calmCur > 0.65) return 80; // 12.5 FPS ultra-light calm drift
      return 55; // ~18 FPS relaxing Viscous Mercury ambient cadence
    }

    function shouldStayStatic(ts, interactive) {
      if (governorPaused && !drawDirty) return true;
      if ((softwareGlDetected || (isLowPowerMode?.() && !gl)) && !drawDirty && !interactive) return true;
      if (!drawDirty && !interactive && calmTarget >= 0.35 && (ts - lastActivityTs) >= IDLE_SETTLE_MS) {
        idlePaused = true;
        return true;
      }
      return false;
    }

    function tick(now) {
      rafId = 0;
      const wasFromTimer = fromTimer;
      fromTimer = false;
      if (!isSurfaceVisible()) return;
      const ts = typeof now === 'number' ? now : perfNow();
      const interactive = isInteractiveNow();
      if (shouldStayStatic(ts, interactive)) {
        lastTargetFps = 0;
        return;
      }
      const minInterval = targetFrameIntervalMs();
      lastTargetFps = Math.round(1000 / minInterval);
      if (!drawDirty && !wasFromTimer && lastDrawTs && (ts - lastDrawTs) < minInterval - 4) {
        scheduleNext(minInterval - (ts - lastDrawTs));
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
      const t0 = perfNow();
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
      recordDrawTimingAndGovern(Math.max(0, perfNow() - t0));
      if (!shouldStayStatic(ts, isInteractiveNow())) {
        scheduleNext(minInterval);
      } else {
        lastTargetFps = 0;
      }
    }

    function scheduleNext(delayMs) {
      if (prefersReducedMotion() || !isSurfaceVisible() || typeof root.requestAnimationFrame !== 'function') return;
      const wait = Math.max(0, Math.round(delayMs));
      if (wait > 16 && typeof root.setTimeout === 'function') {
        if (rafTimer) return;
        rafTimer = root.setTimeout(() => {
          rafTimer = 0;
          if (!rafId && isSurfaceVisible() && !prefersReducedMotion()) {
            fromTimer = true;
            rafId = root.requestAnimationFrame(tick);
          }
        }, wait);
      } else if (!rafId) {
        rafId = root.requestAnimationFrame(tick);
      }
    }

    function schedule() {
      if (rafId || !isSurfaceVisible()) return;
      if (rafTimer) {
        if (!drawDirty) return;
        if (typeof root.clearTimeout === 'function') root.clearTimeout(rafTimer);
        rafTimer = 0;
      }
      if (prefersReducedMotion() || governorPaused) {
        for (let i = 0; i < 3; i++) { curPri[i] = tgtPri[i]; curSec[i] = tgtSec[i]; curCore[i] = tgtCore[i]; }
        curBright = tgtBright;
        if (drawDirty) drawFrame();
        return;
      }
      if (typeof root.requestAnimationFrame !== 'function') return;
      lastTs = perfNow();
      rafId = root.requestAnimationFrame(tick);
    }

    const syncSettingsButtons = syncBackdropSettingsButtons;

    function applyThemeVisuals(instant = false) {
      surface.setAttribute('data-living-grid', theme);
      surface.setAttribute('data-living-texture', texture);
      if (canvas) canvas.style.display = theme === 'off' || !hasRenderer ? 'none' : '';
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
      if (!opts.fromServer) texSetEpoch += 1;
      texture = next;
      G.currentGraphBgTexture = next;
      try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
      surface.setAttribute('data-living-texture', next);
      syncTextureButtons(next);
      activeAtlas = null;
      clearStrokeBins();
      markActivity();
      if (theme !== 'off' && hasRenderer) {
        uploadAtlas();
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
      markActivity();
      try { root.localStorage?.setItem(LA_STORAGE_KEY, next); } catch (_) {}
      if (theme !== 'off') {
        ensureRenderer();
        applyThemeVisuals(Boolean(opts.instant || wasOff));
        refreshTheme();
        resize();
        drawDirty = true;
        if (isSurfaceVisible()) {
          tryStartMobileTiltSensor();
          if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
          else schedule();
        }
      } else {
        applyThemeVisuals(true);
        pauseBackdrop(0);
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
      markActivity();
      if (theme !== 'off') {
        drawDirty = true;
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
      return Math.round(next * 100);
    }

    function bindSettingsControls() {
      bindBackdropPrefControls(
        boundPrefListeners,
        (raw) => setTheme(raw, { persist: true }),
        (raw) => setTexture(raw, { persist: true })
      );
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

    // Handle WebGL context loss/restore cleanly (swap <canvas> before 2D fallback so getContext('2d') never returns null)
    function onCtxLost(e) {
      const target = e?.currentTarget || e?.target;
      if (destroyed || releasingGl || (target && (target !== canvas || target._laReleased))) return;
      e?.preventDefault?.();
      stopLoop();
      stopTiltSensor();
      gl = null;
      glState = null;
      uploadedTexture = '';
      clearStrokeBins();
      swapCanvas();
      hasRenderer = initCanvas2D();
      if (hasRenderer && !isUiPaused() && theme !== 'off') {
        applyThemeVisuals(true);
        resize();
        schedule();
      }
    }
    function onCtxRestored(e) {
      const target = e?.currentTarget || e?.target;
      if (destroyed || softwareGlDetected || (target && target !== canvas) || theme === 'off' || isUiPaused()) return;
      ctx2d = null;
      uploadedTexture = '';
      ensureAtlas();
      hasRenderer = initWebGL();
      if (hasRenderer) {
        applyThemeVisuals(false);
        resize();
        schedule();
      }
    }

    // Observe surface resizes, theme mutations, and tab visibility
    let ro = null;
    if (typeof root.ResizeObserver === 'function') {
      ro = new root.ResizeObserver(() => {
        boxDirty = true;
        cachedSvgBaseDirty = true;
        if (!isSurfaceDomVisible(true)) {
          if (hasRenderer || (canvas && (canvas.width || canvas.height))) pauseBackdrop(0);
          return;
        }
        resize();
        if (isSurfaceVisible()) schedule();
      });
      ro.observe(surface);
    }
    let mo = null;
    if (typeof root.MutationObserver === 'function' && document.documentElement) {
      mo = new root.MutationObserver(() => {
        refreshTheme();
        applyThemeVisuals();
        if (theme !== 'off') {
          drawDirty = true;
          schedule();
        }
      });
      mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class'] });
    }
    let surfaceIO = null;
    if (typeof root.IntersectionObserver === 'function') {
      try {
        surfaceIO = new root.IntersectionObserver((entries) => {
          const ent = entries[entries.length - 1];
          if (!ent) return;
          const next = Boolean(ent.isIntersecting);
          if (next === surfaceInViewport) return;
          surfaceInViewport = next;
          if (next) resumeBackdrop(false);
          else pauseBackdrop(OCCLUDED_RELEASE_MS);
        }, { threshold: 0 });
        surfaceIO.observe(surface);
      } catch (_) { surfaceIO = null; }
    }
    const unsubVis = visibilityApi.subscribe(({ paused, hidden }) => {
      if (paused) pauseBackdrop(hidden ? HIDDEN_RELEASE_MS : OCCLUDED_RELEASE_MS);
      else resumeBackdrop(true);
    });
    const unsubDetail = subscribeDetail((open) => {
      if (open) pauseBackdrop(MODAL_RELEASE_MS, true);
      else resumeBackdrop(false);
    });
    const onFocus = () => { if (!isUiPaused()) hydrateFromServerPrefs(false); };
    const onPageHide = () => pauseBackdrop(0);
    if (typeof root.addEventListener === 'function') {
      root.addEventListener('focus', onFocus);
      root.addEventListener('pagehide', onPageHide);
    }

    let visDomMo = null;
    if (typeof root.MutationObserver === 'function' && typeof surface.closest === 'function') {
      const targets = new Set();
      for (const el of [
        viewport,
        surface,
        surface.closest('.tab-panel'),
        surface.closest('.subtab-panel'),
        surface.closest('#sw-ov-graph-view'),
        surface.closest('#swarm-workspace'),
        surface.closest('#swarm-empty'),
      ]) {
        if (el) targets.add(el);
      }
      if (targets.size > 0) {
        visDomMo = new root.MutationObserver(() => {
          if (
            surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]')
            || (typeof viewport.closest === 'function' && viewport.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]'))
            || viewport.hidden || surface.hidden
            || viewport.classList?.contains?.('hidden') || surface.classList?.contains?.('hidden')
          ) {
            pauseBackdrop(0);
          } else {
            resumeBackdrop(false);
            gyroSchedule?.();
          }
        });
        targets.forEach((el) => visDomMo.observe(el, { attributes: true, attributeFilter: ['class', 'hidden'] }));
      }
    }

    if (theme !== 'off' && !isUiPaused() && isSurfaceDomVisible(true)) ensureRenderer();
    refreshTheme();
    bindSettingsControls();
    applyThemeVisuals(true);
    if (theme !== 'off' && hasRenderer && !isUiPaused()) {
      resize();
      if (isSurfaceVisible()) {
        tryStartMobileTiltSensor();
        schedule();
      }
    }
    hydrateFromServerPrefs(true);

    const api = {
      syncGraph({ orientation: orient, zoom: z, nodes, pos }) {
        zoom = Math.max(0.65, Math.min(2.0, Number(z) || 1));
        targetWindAng = orient === 'LR' ? 0.24 : 0.62;
        const { sampled, hasRunning, allDone } = sampleBackdropNodes(nodes, pos);
        activeGraphData = { nodes: sampled, pos: pos || null };
        calmTarget = hasRunning ? 0.08 : (allDone ? 0.82 : 0.35);
        hasSvgBase = false;
        cachedSvgBaseDirty = true;
        originDirty = true;
        nodesDirty = true;
        drawDirty = true;
        markActivity();
        if (theme !== 'off') {
          if (!hasRenderer || cssW < 8 || cssH < 8) resize();
          if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') {
            syncOriginAndNodes();
            drawFrame();
          } else {
            schedule();
          }
        }
      },
      syncViewport(nextZoom) {
        if (typeof nextZoom === 'number' && Number.isFinite(nextZoom) && nextZoom > 0) {
          const clamped = Math.max(0.65, Math.min(2.0, nextZoom));
          if (clamped !== zoom) {
            zoom = clamped;
            hasSvgBase = false;
            cachedSvgBaseDirty = true;
          }
        }
        originDirty = true;
        nodesDirty = true;
        drawDirty = true;
        markActivity();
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
        drawDirty = true;
        markActivity();
        schedule();
      },
      setGravityTarget(gx, gy) {
        if (theme === 'off' || !hasRenderer || prefersReducedMotion()) return;
        sloshTargetX = Math.max(-1, Math.min(1, Number(gx) || 0));
        sloshTargetY = Math.max(-1, Math.min(1, Number(gy) || 0));
        drawDirty = true;
        markActivity();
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
        drawDirty = true;
        markActivity();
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
        markActivity();
        schedule();
      },
      resize,
      releaseNow,
      setTheme,
      getTheme: () => theme,
      setTexture,
      getTexture: () => texture,
      setBrightness,
      getBrightness: () => Math.round(tgtBright * 100),
      getPerfStats: () => ({
        draws: drawCount,
        backingW: canvas?.width || 0,
        backingH: canvas?.height || 0,
        renderScale: Number(dpr.toFixed(3)),
        targetFps: lastTargetFps,
        sloshSpeed: Number(sloshSpeed.toFixed(3)),
        sloshSplash: Number(sloshSplash.toFixed(3)),
        sensorMode,
        webgl: Boolean(gl),
        twoPass: Boolean(glState?.twoPass),
        softwareGl: softwareGlDetected,
        lowPower: Boolean(softwareGlDetected || isLowPowerMode?.()),
        governorTier,
        idlePaused,
        drawMsEma: Number(drawMsEma.toFixed(2)),
        sampledNodes: activeGraphData.nodes.length,
        paused: isUiPaused(),
      }),
      hydrateFromServerPrefs,
      destroy() {
        if (destroyed) return;
        destroyed = true;
        releaseNow();
        for (let i = 0; i < boundPrefListeners.length; i++) {
          const { el, handler, key } = boundPrefListeners[i];
          el?.removeEventListener?.('click', handler);
          if (el?.dataset) delete el.dataset[key];
        }
        boundPrefListeners.length = 0;
        ro?.disconnect();
        mo?.disconnect();
        visDomMo?.disconnect();
        surfaceIO?.disconnect();
        unsubVis?.();
        unsubDetail?.();
        try { bc?.close(); } catch (_) {}
        try { texBc?.close(); } catch (_) {}
        if (typeof root.removeEventListener === 'function') {
          root.removeEventListener('focus', onFocus);
          root.removeEventListener('pagehide', onPageHide);
        }
        activeGraphData = { nodes: [], pos: null };
        rankedScratch.length = 0;
        imgCache = null;
        clearStrokeBins();
        if (surface._laProbe) { surface._laProbe.remove?.(); delete surface._laProbe; }
        unmountCanvas(canvas);
        canvas = null;
        if (N.livingGrid === api) N.livingGrid = null;
      },
    };
    if (createOpts?.isPrimary !== false) N.livingGrid = api;
    return api;
  }
  G.createLivingAsciiGrid = createLivingAsciiGrid;
})(window);
