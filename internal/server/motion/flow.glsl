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
