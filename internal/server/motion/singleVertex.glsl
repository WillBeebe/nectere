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
