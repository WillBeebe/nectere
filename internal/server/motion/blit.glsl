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
