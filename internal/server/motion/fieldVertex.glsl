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
