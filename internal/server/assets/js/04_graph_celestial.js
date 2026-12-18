(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});

  // Lazily initialized procedural celestial badge renderer (Floating Living
  // Orrery) for Astra, Sol, Terra, and Luna. Zero allocations or atlas work
  // occur until the first celestial badge is drawn.
  const DEFAULT_TW = 256;
  const DEFAULT_TH = 128;
  const SR = 96;
  const FRAME_HZ = 10;

  function getCelestialConfig() {
    const lowPower = Boolean(N._graphInternals?.isLowPowerMode?.());
    return {
      lowPower,
      tw: lowPower ? 128 : DEFAULT_TW,
      th: lowPower ? 64 : DEFAULT_TH,
      oct: lowPower ? 2 : 4,
      frameHz: lowPower ? 0 : FRAME_HZ,
    };
  }
  const TWO_PI = Math.PI * 2;
  const INV_TWO_PI = 1 / TWO_PI;
  const INV_PI = 1 / Math.PI;
  const DEG = Math.PI / 180;

  const BODY_COLORS = Object.freeze({
    astra: Object.freeze([[56, 189, 248], [129, 140, 248]]),
    sol:   Object.freeze([[251, 191, 36], [249, 115, 22]]),
    terra: Object.freeze([[59, 130, 246], [45, 212, 191]]),
    luna:  Object.freeze([[148, 163, 184], [125, 211, 252]]),
  });

  const clamp = (v, lo, hi) => (v < lo ? lo : v > hi ? hi : v);
  const lerp = (a, b, t) => a + (b - a) * t;
  const smoothstep = (e0, e1, x) => {
    const t = clamp((x - e0) / (e1 - e0), 0, 1);
    return t * t * (3 - 2 * t);
  };
  const rgbA = (rgb, a) => `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${clamp(a, 0, 1).toFixed(3)})`;
  const tmpC1 = [0, 0, 0];
  const tmpC2 = [0, 0, 0];
  function liftRgbInto(out, rgb, b) {
    if (b <= 1) return rgb;
    const l = (b - 1) * 0.34;
    out[0] = Math.min(255, Math.round(rgb[0] + (255 - rgb[0]) * l));
    out[1] = Math.min(255, Math.round(rgb[1] + (255 - rgb[1]) * l));
    out[2] = Math.min(255, Math.round(rgb[2] + (255 - rgb[2]) * l));
    return out;
  }
  function norm3(x, y, z) {
    const l = Math.hypot(x, y, z) || 1;
    return [x / l, y / l, z / l];
  }
  function roundRectPath(ctx, x, y, w, h, r) {
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') {
      ctx.roundRect(x, y, w, h, r);
      return;
    }
    const rr = Math.min(r, w * 0.5, h * 0.5);
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  // Deterministic 3D value noise for seamless spherical textures.
  function hash3(ix, iy, iz) {
    let n = (ix * 374761393 + iy * 668265263 + iz * 2147483647) | 0;
    n = (n ^ (n >>> 13)) * 1274126177;
    return ((n ^ (n >>> 16)) >>> 0) / 4294967295;
  }
  function vnoise3(x, y, z) {
    const ix = Math.floor(x), iy = Math.floor(y), iz = Math.floor(z);
    const fx = x - ix, fy = y - iy, fz = z - iz;
    const ux = fx * fx * (3 - 2 * fx);
    const uy = fy * fy * (3 - 2 * fy);
    const uz = fz * fz * (3 - 2 * fz);
    const n000 = hash3(ix, iy, iz), n100 = hash3(ix + 1, iy, iz);
    const n010 = hash3(ix, iy + 1, iz), n110 = hash3(ix + 1, iy + 1, iz);
    const n001 = hash3(ix, iy, iz + 1), n101 = hash3(ix + 1, iy, iz + 1);
    const n011 = hash3(ix, iy + 1, iz + 1), n111 = hash3(ix + 1, iy + 1, iz + 1);
    return lerp(
      lerp(lerp(n000, n100, ux), lerp(n010, n110, ux), uy),
      lerp(lerp(n001, n101, ux), lerp(n011, n111, ux), uy),
      uz
    );
  }
  function fbm3(x, y, z, oct = 3) {
    let sum = 0, amp = 0.5, freq = 1, norm = 0;
    for (let i = 0; i < oct; i += 1) {
      sum += vnoise3(x * freq, y * freq, z * freq) * amp;
      norm += amp;
      amp *= 0.5;
      freq *= 2.02;
    }
    return sum / norm;
  }

  const CONTINENTS = [
    // North America + Central America
    [[-168,66],[-162,70],[-141,70],[-126,71],[-110,69],[-94,69],[-85,66],[-93,61],[-92,56],[-80,52],[-78,61],[-65,60],[-56,52],[-60,46],[-67,45],[-70,42],[-75,36],[-81,31],[-80,25],[-83,29],[-90,29],[-97,26],[-96,19],[-90,21],[-87,21],[-88,16],[-83,14],[-84,10],[-78,8],[-81,7],[-85,10],[-92,15],[-104,19],[-110,24],[-114,31],[-117,32],[-122,37],[-124,42],[-124,49],[-132,54],[-140,60],[-151,60],[-162,55],[-166,60]],
    // Baja peninsula
    [[-116.8,32.5],[-114.6,31.2],[-109.8,23.2],[-111.5,24.2],[-114.5,28.5]],
    // Greenland
    [[-44,60],[-52,65],[-55,74],[-70,77],[-52,82],[-32,83],[-18,81],[-20,73],[-26,68],[-38,65]],
    // Baffin / Canadian Arctic
    [[-82,73],[-65,67],[-66,62],[-77,64],[-84,70]],
    [[-116,72.5],[-104,72],[-104,69],[-116,69]],
    [[-84,82],[-65,83],[-75,77],[-88,78]],
    // Iceland
    [[-24,65],[-18,66.2],[-14,65],[-16,63.5],[-22,64]],
    // Cuba & Hispaniola
    [[-84.5,22],[-79,22.8],[-74.5,20.2],[-77,20],[-82,21.5]],
    [[-74,18.5],[-69,19.2],[-68.5,18.2],[-72,18]],
    // South America
    [[-78,9],[-75,11],[-70,12],[-62,10],[-51,1],[-44,-2],[-35,-6],[-35,-10],[-39,-16],[-41,-22],[-48,-26],[-53,-34],[-58,-38],[-65,-42],[-67,-50],[-69,-55],[-73,-53],[-74,-46],[-72,-35],[-71,-18],[-81,-5],[-80,1]],
    // UK & Ireland
    [[-5.8,50],[-5,55],[-6,58],[-2,58],[0,53],[1.8,51.2],[-2,50.5]],
    [[-10,52],[-9,55],[-6,54.5],[-6.5,52]],
    // Eurasia (non-self-intersecting clockwise contour)
    [[-9,37],[-9,43],[-2,43.5],[-4.5,48.2],[2,51],[5,53],[8.5,54.5],[10,57.5],[12,55.5],[14.5,54],[19.5,54.8],[21,56.5],[24.5,59.5],[29,60],[21.5,61],[21.5,63.5],[25,65.5],[21.5,64],[17.5,61],[18,59],[16,56],[13,56],[12,57.5],[11,59],[8,58.2],[5.2,60.5],[6,63],[13.5,67],[19,70],[26,71],[31,70],[41,67],[40,65],[45,67],[55,68.5],[68,72.5],[73,72.5],[86,73.5],[104,77.2],[115,74],[136,72.2],[158,70],[179,66],[170,60],[162,59],[162.5,55],[157,51],[156,57],[160,61.5],[146,59.5],[136,56],[140,52],[135,44.5],[131,42.5],[129.5,35.2],[126.5,35],[126,39.5],[122,40],[118,39],[121,37.2],[121.8,31.2],[120.5,27],[116,23],[110,20.5],[106,20.5],[109.2,13],[105,8.8],[102,12],[100.5,13.5],[100,8.5],[103.8,1.3],[100,5],[98,16],[94,16],[92,22],[88,22],[85,19.5],[80.2,13],[77.5,8.1],[75,14],[72.8,19],[72,22],[69,22.5],[67,25],[62,25.2],[56.5,26.5],[50,30],[48,29.5],[51.5,25],[55,25],[59.5,22.5],[54,17],[44,12.7],[42,16],[39,21.5],[35,28.5],[34.5,29.5],[33,28],[32.6,31.2],[34.8,32],[36,36.5],[34,36.2],[30,36.3],[27,37],[26.3,40],[26,40.8],[23,40.3],[23.5,37.8],[22.5,36.5],[20.5,39],[19,42],[14.5,45.2],[12.5,45.4],[14,42.8],[18.2,40.2],[16.8,40.2],[16,38],[14.2,40.8],[12.2,42],[9,44.4],[5,43.3],[3,42.4],[0,39.2],[-1,37.6],[-5.5,36]],
    // Sicily, Sardinia, Cyprus, Novaya Zemlya
    [[12.5,37.8],[15.5,38.2],[15.1,36.8]],
    [[8.5,41],[9.7,41],[9.5,39],[8.4,39]],
    [[53,71],[60,75],[68,77],[64,74],[57,70.5]],
    // Africa
    [[-6,35.5],[3,36.8],[11,37],[11,33],[15,32],[20,32.5],[25,31.5],[32.5,31.2],[35,24],[39,18],[43.3,12.5],[51.2,11.8],[49,6],[41,-1],[40,-10],[40.5,-15],[35,-20],[32.5,-26],[28,-33],[20,-34.8],[18.4,-34],[15,-26],[12,-16],[12,-6],[9,1],[9,4.5],[3,6.3],[-4,5.2],[-8,4.5],[-13,9],[-17.4,14.7],[-16,21],[-13,28],[-9.5,32]],
    // Madagascar & Sri Lanka
    [[49.5,-12.5],[50.3,-15.5],[47,-25],[44,-25],[44.5,-19],[48,-13.5]],
    [[80,9.5],[81.8,7.5],[80.5,6],[79.7,7.5]],
    // Japan, Taiwan, Sakhalin
    [[130,31.5],[131,34],[136,34.5],[140.5,35.5],[141.8,40],[140,41],[139,38],[135.5,35.8],[131,34]],
    [[140.5,41.8],[145.5,43.3],[144.5,45.2],[141.5,45.3],[140.2,43.2]],
    [[121.5,25.2],[121.8,23],[120.8,22],[120.2,23.5]],
    [[142,54],[143.8,51],[143.2,46.5],[141.8,47.5]],
    // Maritime SE Asia
    [[95.5,5.5],[99,3],[105.5,-5.8],[103.5,-5],[97,1]],
    [[105.5,-6.2],[114.5,-7.8],[114,-8.6],[106,-7.2]],
    [[109,1],[115,5],[118.5,6],[119,1],[116,-3.5],[111,-3]],
    [[119,-5],[121,-1],[125,1.5],[124,-4]],
    [[132,-1.5],[141,-2.5],[148,-7],[150.5,-10],[147,-9.5],[142,-8.5],[138,-6],[134,-3.5]],
    [[120,18.5],[122.5,17],[124,13],[126,7],[124,6.5],[122,10],[120.5,14.5]],
    // Australia & Tasmania
    [[114,-22],[122,-18],[129,-14],[131,-12],[136,-12.2],[136,-15.5],[141,-17],[142.5,-11],[146,-18],[150.5,-22.5],[153.5,-28],[151,-34],[149.8,-37.5],[145,-38.5],[140,-37.5],[135,-34],[131,-31.5],[124,-33.5],[115,-34.2],[115,-31],[113.5,-26]],
    [[145,-40.8],[148,-40.9],[147.8,-43.4],[145.5,-43]],
    // New Zealand
    [[173,-35],[178,-37.8],[175.5,-41.2],[173.8,-39]],
    [[174,-41.5],[171,-44.5],[167,-46.3],[168,-43.5],[172,-41.2]],
    // Antarctica
    [[-180,-72],[-150,-75],[-120,-74],[-90,-73],[-62,-64],[-56,-64],[-60,-73],[-40,-77],[-20,-74],[0,-70],[30,-69],[60,-68],[80,-69],[100,-66],[130,-66.5],[160,-70],[170,-72],[165,-78],[180,-78],[180,-90],[-180,-90]],
  ];

  const INLAND_SEAS = [
    [[28,42],[31,46.5],[38,45],[41.5,41.5],[36,41.5],[29,41.2]], // Black Sea
    [[48,47],[53,45],[53.5,37],[49.5,37],[48,42]], // Caspian Sea
    [[-92,47],[-84,46.5],[-82,42.5],[-88,42],[-87,45],[-90,47.5]], // Great Lakes
    [[31.5,-1],[34.5,-1],[34,-3.5],[31.5,-3]], // Lake Victoria
  ];

  // Real city light hubs [lon, lat, intensity, spread]
  const CITY_HUBS = [
    [-74,40.7,1,3.2],[-71,42.3,0.8,2.2],[-77,38.9,0.85,2.4],[-87.6,41.8,0.85,2.8],[-84.4,33.7,0.7,2.4],
    [-80.2,25.8,0.8,2.0],[-95.4,29.7,0.8,2.5],[-96.8,32.8,0.75,2.2],[-118.2,34,0.95,2.8],[-122.4,37.7,0.8,2.2],
    [-122.3,47.6,0.65,1.8],[-79.4,43.6,0.75,2.2],[-73.6,45.5,0.65,1.8],[-99.1,19.4,0.9,2.4],
    [-46.6,-23.5,0.9,2.6],[-43.2,-22.9,0.8,2.0],[-58.4,-34.6,0.85,2.4],[-70.6,-33.4,0.6,1.6],[-74.1,4.6,0.6,1.8],
    [-0.1,51.5,1,2.8],[2.3,48.8,0.95,2.8],[4.9,52.3,0.95,2.6],[9.2,45.4,0.95,2.8],[12.5,41.9,0.8,2.2],
    [13.4,52.5,0.85,2.6],[-3.7,40.4,0.8,2.4],[2.1,41.4,0.75,1.8],[21,52.2,0.75,2.6],[37.6,55.7,0.95,3.2],
    [29,41,0.85,2.4],[31.2,30,1,2.4],[31.5,26,0.7,1.4],[34.8,32,0.8,1.8],[46.7,24.7,0.75,2.2],[55.3,25.2,0.9,2.2],
    [51.4,35.7,0.8,2.2],[3.4,6.5,0.75,2.0],[28,-26.2,0.8,2.2],
    [77.2,28.6,1,3.4],[72.8,19,0.95,2.8],[88.3,22.5,0.9,3.0],[77.6,13,0.85,2.4],[80.2,13,0.8,2.2],
    [116.4,39.9,1,3.6],[121.5,31.2,1,3.6],[113.3,23.1,1,3.4],[114.3,30.6,0.85,3.0],[104,30.6,0.75,2.4],
    [127,37.5,0.95,2.2],[139.7,35.7,1,2.6],[135.5,34.7,0.95,2.2],[121.5,25,0.85,1.6],
    [100.5,13.7,0.8,2.2],[103.8,1.3,0.9,1.8],[106.8,-6.2,0.85,2.2],[121,14.6,0.8,1.8],
    [151.2,-33.8,0.8,2.0],[144.9,-37.8,0.75,1.8],
  ];

  // Real arid desert regions [lon, lat, rx, ry, strength]
  const DESERTS = [
    [12, 23, 28, 10, 1.0],   // Sahara
    [46, 23, 12, 7, 0.95],   // Arabia
    [58, 32, 11, 7, 0.78],   // Iran / Karakum
    [98, 41, 18, 6, 0.72],   // Gobi / Taklamakan
    [71, 27, 6, 4.5, 0.78],  // Thar
    [-112, 33, 9, 6, 0.80],  // Sonora / Mojave / SW US
    [131, -24, 15, 8, 0.90], // Australian Outback
    [19, -24, 6, 6, 0.70],   // Namib / Kalahari
    [-69, -23, 3.5, 9, 0.75],// Atacama
    [47, 7, 6, 4, 0.65],     // Horn of Africa
  ];

  function computeTerraRow(stAtlas, y, oct, step) {
    const { tw, th, maskData, shelf, albedo, clouds } = stAtlas;
    const lat = 90 - ((y + 0.5) / th) * 180;
    const latR = lat * Math.PI / 180;
    const cosLat = Math.cos(latR), sinLat = Math.sin(latR);
    const absLat = Math.abs(lat);
    const cloudOct = Math.max(2, oct - 1);
    const maxDy = step > 1 ? Math.min(step, th - y) : 1;
    for (let x = 0; x < tw; x += step) {
      const lon = ((x + 0.5) / tw) * 360 - 180;
      const lonR = lon * Math.PI / 180;
      const sx = cosLat * Math.cos(lonR);
      const sy = sinLat;
      const sz = cosLat * Math.sin(lonR);

      const idx = y * tw + x;
      const n = fbm3(sx * 4.5 + 3.1, sy * 4.5 - 1.7, sz * 4.5 + 2.3, oct);
      const rawLand = maskData[idx * 4] / 255;
      // Subtle coastline micro-detail
      const isLand = (rawLand > 0.42 || (rawLand > 0.15 && n > 0.54)) ? 1 : 0;

      let r, g, b;
      if (!isLand) {
        const sh = clamp(shelf[idx] * 2.4, 0, 1);
        const bath = (n - 0.5) * 18;
        // Deep abyssal -> coastal turquoise
        r = lerp(8, 22, sh) + bath * 0.25;
        g = lerp(34, 122, sh) + bath * 0.6;
        b = lerp(78, 168, sh) + bath * 0.85;
        // Polar sea ice
        if (absLat > 78 + (n - 0.5) * 8) {
          r = 212; g = 228; b = 242;
        }
      } else {
        // Base vegetation gradient by latitude
        const trop = smoothstep(26, 4, absLat);
        const boreal = smoothstep(50, 68, absLat);
        r = lerp(52, 26, trop); g = lerp(118, 96, trop); b = lerp(56, 46, trop);
        r = lerp(r, 64, boreal); g = lerp(g, 92, boreal); b = lerp(b, 68, boreal);

        // Real desert overlay
        let arid = 0;
        for (let di = 0; di < DESERTS.length; di++) {
          const d = DESERTS[di];
          const dl = (lon - d[0]) / d[2];
          const da = (lat - d[1]) / d[3];
          const w = Math.exp(-(dl * dl + da * da) * 1.45) * d[4];
          if (w > arid) arid = w;
        }
        arid = clamp(arid + (n - 0.5) * 0.28 * arid, 0, 1);
        r = lerp(r, 208, arid);
        g = lerp(g, 174, arid);
        b = lerp(b, 114, arid);

        // Mountains (Himalayas, Andes, Rockies)
        const him = Math.exp(-(((lon - 87) / 14) ** 2 + ((lat - 31) / 5) ** 2) * 1.6);
        const andes = Math.exp(-(((lon + 70) / 3.8) ** 2 + ((lat + 18) / 22) ** 2) * 1.6);
        const mtn = clamp(Math.max(him, andes * 0.72) + (n - 0.5) * 0.22, 0, 1);
        if (mtn > 0.35) {
          const mt = smoothstep(0.35, 0.85, mtn);
          r = lerp(r, 158, mt); g = lerp(g, 148, mt); b = lerp(b, 138, mt);
          if (mtn > 0.72) {
            const sn = smoothstep(0.72, 0.95, mtn);
            r = lerp(r, 238, sn); g = lerp(g, 244, sn); b = lerp(b, 250, sn);
          }
        }

        // Greenland & Antarctica & polar ice
        const isGreenland = lon > -68 && lon < -18 && lat > 61 && lat < 83;
        const iceLat = (lat < -63) || (isGreenland && n > 0.34) || (absLat > 73 + (n - 0.5) * 7);
        if (iceLat) {
          r = 228 + (n - 0.5) * 18;
          g = 238 + (n - 0.5) * 16;
          b = 248 + (n - 0.5) * 12;
        } else {
          const detail = (n - 0.5) * 28;
          r += detail; g += detail * 1.05; b += detail * 0.7;
        }
      }

      // Swirled cloud field (ITCZ equatorial band + mid-lat storms, drier subtropics ±25°)
      const swirl = fbm3(sx * 2.2 - 4.1, sy * 3.1 + 1.2, sz * 2.2 + 5.7, cloudOct);
      const wAng = (swirl - 0.5) * 1.5;
      const wx = sx * Math.cos(wAng) - sz * Math.sin(wAng);
      const wz = sx * Math.sin(wAng) + sz * Math.cos(wAng);
      const cn = fbm3(wx * 5.2 + 1.3, sy * 7.4 - 2.4, wz * 5.2 - 3.8, oct);
      const itcz = Math.exp(-Math.pow((lat - 3) / 10, 2)) * 0.16;
      const midLat = Math.exp(-Math.pow((absLat - 48) / 15, 2)) * 0.14;
      const subtropDry = Math.exp(-Math.pow((absLat - 25) / 8, 2)) * 0.14;
      const cVal = smoothstep(0.50, 0.73, cn + itcz + midLat - subtropDry);

      const rb = clamp(r, 0, 255);
      const gb = clamp(g, 0, 255);
      const bb = clamp(b, 0, 255);
      const lb = isLand ? 255 : 0;
      const cb = clamp(Math.round(cVal * 255), 0, 255);

      const maxDx = step > 1 ? Math.min(step, tw - x) : 1;
      for (let dy = 0; dy < maxDy; dy++) {
        const rowOff = (y + dy) * tw;
        for (let dx = 0; dx < maxDx; dx++) {
          const di = rowOff + x + dx;
          albedo[di * 4] = rb;
          albedo[di * 4 + 1] = gb;
          albedo[di * 4 + 2] = bb;
          albedo[di * 4 + 3] = lb;
          clouds[di] = cb;
        }
      }
    }
  }

  function stampTerraCities(stAtlas) {
    const { tw, th, albedo, lights } = stAtlas;
    const cityScale = tw / 256;
    for (const [clon, clat, cint, rawSpread] of CITY_HUBS) {
      const cspread = rawSpread * cityScale;
      const cy = Math.round(((90 - clat) / 180) * th);
      const cx = Math.round(((clon + 180) / 360) * tw);
      const rad = Math.ceil(cspread * 1.25);
      for (let dy = -rad; dy <= rad; dy++) {
        const py = cy + dy;
        if (py < 0 || py >= th) continue;
        for (let dx = -rad; dx <= rad; dx++) {
          const px = (cx + dx + tw) % tw;
          const idx = py * tw + px;
          if (!albedo[idx * 4 + 3]) continue;
          const d2 = (dx * dx + dy * dy) / (cspread * cspread * 0.65);
          if (d2 > 3.5) continue;
          const jitter = 0.55 + 0.45 * hash3(px, py, 91);
          const v = Math.exp(-d2) * cint * jitter * 255;
          if (v > lights[idx]) lights[idx] = clamp(Math.round(v), 0, 255);
        }
      }
    }
  }

  function buildTerraAtlas(cfg) {
    const tw = cfg?.tw || DEFAULT_TW;
    const th = cfg?.th || DEFAULT_TH;
    const maskCv = document.createElement('canvas');
    maskCv.width = tw; maskCv.height = th;
    const mctx = maskCv.getContext('2d');
    mctx.fillStyle = '#000';
    mctx.fillRect(0, 0, tw, th);

    // Draw shallow coastal shelf blur first on blue channel
    const drawPoly = (poly) => {
      mctx.beginPath();
      for (let i = 0; i < poly.length; i++) {
        const x = ((poly[i][0] + 180) / 360) * tw;
        const y = ((90 - poly[i][1]) / 180) * th;
        if (i === 0) mctx.moveTo(x, y);
        else mctx.lineTo(x, y);
      }
      mctx.closePath();
      mctx.fill();
    };
    mctx.fillStyle = '#fff';
    for (const p of CONTINENTS) drawPoly(p);
    mctx.fillStyle = '#000';
    for (const p of INLAND_SEAS) drawPoly(p);
    const maskData = mctx.getImageData(0, 0, tw, th).data;
    maskCv.width = 0;
    maskCv.height = 0;

    // Shelf proximity blur (O(1) sliding window separable box, 2 passes)
    const shelf = new Float32Array(tw * th);
    for (let i = 0; i < tw * th; i++) shelf[i] = maskData[i * 4] / 255;
    const tmp = new Float32Array(tw * th);
    const passes = cfg?.lowPower ? 2 : 3;
    for (let pass = 0; pass < passes; pass++) {
      for (let y = 0; y < th; y++) {
        const row = y * tw;
        let sum = shelf[row + ((tw - 2) % tw)] + shelf[row + ((tw - 1) % tw)] + shelf[row] + shelf[row + (1 % tw)] + shelf[row + (2 % tw)];
        for (let x = 0; x < tw; x++) {
          tmp[row + x] = sum * 0.2;
          sum += shelf[row + ((x + 3) % tw)] - shelf[row + ((x - 2 + tw) % tw)];
        }
      }
      for (let x = 0; x < tw; x++) {
        let sum = tmp[x] * 2 + tmp[x] + tmp[Math.min(1, th - 1) * tw + x] + tmp[Math.min(2, th - 1) * tw + x];
        for (let y = 0; y < th; y++) {
          shelf[y * tw + x] = sum * 0.2;
          sum += tmp[Math.min(y + 3, th - 1) * tw + x] - tmp[Math.max(y - 2, 0) * tw + x];
        }
      }
    }

    const albedo = new Uint8Array(tw * th * 4); // R,G,B, isLand(0..255)
    const clouds = new Uint8Array(tw * th);
    const lights = new Uint8Array(tw * th);
    const atlas = { tw, th, albedo, clouds, lights, maskData, shelf, refined: Boolean(cfg?.lowPower), nextRow: 0 };

    // Fast coarse synchronous pass so frame 1 renders an immediate textured Earth
    const initOct = 2;
    for (let y = 0; y < th; y += 2) computeTerraRow(atlas, y, initOct, 2);
    stampTerraCities(atlas);
    if (cfg?.lowPower) {
      atlas.maskData = null;
      atlas.shelf = null;
    }
    return atlas;
  }

  const LUNAR_MARIA = [
    [-57,  18, 28, 30, 0.88, -0.25], // Oceanus Procellarum
    [-44,  -2, 16, 14, 0.72,  0.15], // Procellarum south
    [-16,  33, 21, 17, 0.92,  0.10], // Mare Imbrium
    [ 17.5,28, 12.5,11.5,0.88, 0.0], // Mare Serenitatis
    [ 31,   8.5,15, 11.5,0.92,-0.2], // Mare Tranquillitatis
    [ 59,  17,  9.5, 7.2,0.96, 0.08],// Mare Crisium (iconic isolated oval!)
    [ 51,  -8, 12, 12, 0.82,  0.1],  // Mare Fecunditatis
    [ 35, -15,  7.5, 6.5,0.85, 0.0], // Mare Nectaris
    [-17, -21, 14, 11, 0.80, -0.15], // Mare Nubium
    [-39, -24,  9,  8, 0.88,  0.0],  // Mare Humorum
    [  1,  56, 38,  5.5,0.72, 0.0],  // Mare Frigoris
    [  4,  13,  8,  5.5,0.74, 0.2],  // Mare Vaporum
    [-23, -10,  7.5, 5.5,0.70,0.0],  // Mare Cognitum
    [-31,   7,  8.5, 6.5,0.72,0.1],  // Mare Insularum
    [ 68,  -3,  6.5, 7.5,0.68,0.0],  // Mare Smythii
    [-160,-53, 38, 30, 0.42,  0.0],  // South Pole-Aitken basin (far side)
  ];

  // [lon, lat, radiusDeg, depth, ejectaBright, rayCount, darkFloor]
  const LUNAR_CRATERS = [
    [-11.4, -43.3, 4.2, 0.95, 0.98, 9, false], // Tycho (iconic rays!)
    [-20.1,   9.6, 4.5, 0.92, 0.92, 7, false], // Copernicus
    [-38.0,   8.1, 2.6, 0.78, 0.82, 5, false], // Kepler
    [-47.4,  23.7, 2.8, 0.82, 1.00, 6, false], // Aristarchus (brightest!)
    [ -9.3,  51.6, 3.8, 0.80, 0.15, 0, true ], // Plato (dark floor!)
    [-68.4,  -5.2, 5.0, 0.72, 0.10, 0, true ], // Grimaldi (very dark!)
    [-14.7, -58.6, 6.8, 0.85, 0.25, 0, false], // Clavius
    [ -1.8,  -9.2, 4.4, 0.72, 0.18, 0, false], // Ptolemaeus
    [ -2.8, -13.4, 3.4, 0.68, 0.18, 0, false], // Alphonsus
    [ -1.9, -18.2, 2.8, 0.68, 0.20, 0, false], // Arzachel
    [ 61.0,  -8.9, 4.0, 0.78, 0.55, 4, false], // Langrenus
    [ -4.0,  29.7, 3.0, 0.70, 0.22, 0, false], // Archimedes
    [-11.3,  14.5, 2.6, 0.72, 0.30, 0, false], // Eratosthenes
    [ 46.8,  16.1, 2.2, 0.74, 0.78, 5, false], // Proclus
    [ 26.5, -11.4, 3.2, 0.76, 0.45, 0, false], // Theophilus
    [-59.5, -24.5, 3.5, 0.70, 0.20, 0, false], // Gassendi/Mersenius
  ];

  function computeLunaRow(stAtlas, y, oct, step) {
    const { tw, th, albedo, height } = stAtlas;
    const lat = 90 - ((y + 0.5) / th) * 180;
    const latR = lat * DEG;
    const cosLat = Math.cos(latR), sinLat = Math.sin(latR);
    const maxDy = step > 1 ? Math.min(step, th - y) : 1;
    for (let x = 0; x < tw; x += step) {
      const lon = ((x + 0.5) / tw) * 360 - 180;
      const lonR = lon * DEG;
      const sx = cosLat * Math.cos(lonR);
      const sy = sinLat;
      const sz = cosLat * Math.sin(lonR);

      const n0 = fbm3(sx * 2.8 - 1.5, sy * 2.8 + 4.2, sz * 2.8 - 2.3, oct);
      const n1 = fbm3(sx * 5.6 + 7.2, sy * 5.6 - 3.4, sz * 5.6 + 1.1, oct);
      const n2 = fbm3(sx * 16.0 - 2.1, sy * 16.0 + 6.3, sz * 16.0 - 4.7, Math.max(2, oct - 1));

      let alb = 178 + (n0 - 0.5) * 24 + (n1 - 0.5) * 38 + (n2 - 0.5) * 28;
      let h = (n0 - 0.5) * 36 + (n1 - 0.5) * 68 + (n2 - 0.5) * 48;

      let mareMask = 0;
      for (let i = 0; i < LUNAR_MARIA.length; i += 1) {
        const [mlon, mlat, rx, ry, dep, ang] = LUNAR_MARIA[i];
        let dl = lon - mlon;
        if (dl > 180) dl -= 360;
        if (dl < -180) dl += 360;
        const da = lat - mlat;
        const ca = Math.cos(ang), sa = Math.sin(ang);
        const u = (dl * ca - da * sa) / rx;
        const v = (dl * sa + da * ca) / ry;
        const warp = (n0 - 0.5) * 0.50 + (n1 - 0.5) * 0.44 + (n2 - 0.5) * 0.16;
        const dist = Math.sqrt(u * u + v * v) + warp;
        const w = smoothstep(1.14, 0.44, dist) * dep;
        if (w > mareMask) mareMask = w;
      }
      if (mareMask > 0) {
        alb = lerp(alb, 82 + (n0 - 0.5) * 22 + (n1 - 0.5) * 28 + (n2 - 0.5) * 18, mareMask);
        h = lerp(h, -42 + (n2 - 0.5) * 12, mareMask);
      }

      for (let i = 0; i < LUNAR_CRATERS.length; i += 1) {
        const [clon, clat, cr, dep, ej, rays, darkFloor] = LUNAR_CRATERS[i];
        let dl = (lon - clon) * Math.max(0.35, cosLat);
        if (dl > 180) dl -= 360;
        if (dl < -180) dl += 360;
        const da = lat - clat;
        const rn = Math.sqrt(dl * dl + da * da) / cr;
        if (rn < 1.35) {
          if (rn < 0.78) {
            const bowl = 1 - (rn / 0.78) * (rn / 0.78);
            h -= bowl * 62 * dep;
            if (darkFloor) alb = lerp(alb, 68, 0.82);
            else alb += ej * 30 * (1 - bowl * 0.3);
          } else {
            const rim = 1 - Math.abs(rn - 0.96) / 0.36;
            h += Math.max(0, rim) * 56 * dep;
            alb += Math.max(0, rim) * (24 + ej * 28);
          }
        }
        if (ej > 0.35 && rn < 10.5) {
          const ang = Math.atan2(da, dl);
          const halo = Math.exp(-rn * 0.65) * ej * 52;
          let ray = 0;
          if (rays > 0 && rn > 1.0) {
            const streak = Math.pow(0.5 + 0.5 * Math.cos(ang * rays + clon * 0.37), 6);
            const streak2 = Math.pow(0.5 + 0.5 * Math.cos(ang * (rays + 4) - clat * 0.21), 8);
            ray = (streak * 0.7 + streak2 * 0.45) * Math.exp(-(rn - 1) * 0.22) * ej * 58;
          }
          alb += halo + ray;
        }
      }

      const pit = vnoise3(sx * 28, sy * 28, sz * 28);
      if (pit < 0.24 && mareMask < 0.65) {
        h -= (0.24 - pit) * 140;
        alb -= (0.24 - pit) * 32;
      }

      const ab = clamp(Math.round(alb), 28, 252);
      const hb = clamp(Math.round(h), -127, 127);
      const maxDx = step > 1 ? Math.min(step, tw - x) : 1;
      for (let dy = 0; dy < maxDy; dy++) {
        const rowOff = (y + dy) * tw;
        for (let dx = 0; dx < maxDx; dx++) {
          const di = rowOff + x + dx;
          albedo[di] = ab;
          height[di] = hb;
        }
      }
    }
  }

  function buildLunaAtlas(cfg) {
    const tw = cfg?.tw || DEFAULT_TW;
    const th = cfg?.th || DEFAULT_TH;
    const albedo = new Uint8Array(tw * th);
    const height = new Int8Array(tw * th);
    const atlas = { tw, th, albedo, height, refined: Boolean(cfg?.lowPower), nextRow: 0 };
    for (let y = 0; y < th; y += 2) computeLunaRow(atlas, y, 2, 2);
    return atlas;
  }

  const SOL_ACTIVE_REGIONS = [
    [-42, 16, 3.2], [-35, 15, 2.0],
    [ 38,-18, 3.6], [ 45,-17, 2.1],
    [118, 19, 2.9], [124, 18, 1.8],
    [-125,-15, 3.1], [-119,-14, 1.9],
    [ 6,  14, 2.0],
  ];

  function computeSolRow(stAtlas, y, oct, step) {
    const { tw, th, gran1, gran2, spots } = stAtlas;
    const lat = 90 - ((y + 0.5) / th) * 180;
    const latR = lat * DEG;
    const cosLat = Math.cos(latR), sinLat = Math.sin(latR);
    const maxDy = step > 1 ? Math.min(step, th - y) : 1;
    for (let x = 0; x < tw; x += step) {
      const lon = ((x + 0.5) / tw) * 360 - 180;
      const lonR = lon * DEG;
      const sx = cosLat * Math.cos(lonR);
      const sy = sinLat;
      const sz = cosLat * Math.sin(lonR);
      const g1 = 1 - Math.abs(vnoise3(sx * 11, sy * 11, sz * 11) * 2 - 1);
      const g2 = fbm3(sx * 7.5 + 3.2, sy * 7.5 - 1.9, sz * 7.5 + 4.4, oct);
      const gr1 = clamp(Math.round((g1 * 0.55 + g2 * 0.45) * 255), 0, 255);
      const gr2 = clamp(Math.round(fbm3(sx * 15 - 5.1, sy * 15 + 2.8, sz * 15 - 1.3, oct) * 255), 0, 255);

      let sv = 128;
      for (let i = 0; i < SOL_ACTIVE_REGIONS.length; i += 1) {
        const [slon, slat, sr] = SOL_ACTIVE_REGIONS[i];
        let dl = lon - slon;
        if (dl > 180) dl -= 360;
        if (dl < -180) dl += 360;
        const da = lat - slat;
        const d = Math.sqrt(dl * dl + da * da) / sr + (g2 - 0.5) * 0.48;
        if (d < 2.6) {
          if (d < 0.55) sv = Math.min(sv, 24);
          else if (d < 1.18) sv = Math.min(sv, lerp(38, 128, (d - 0.55) / 0.63));
          else {
            const fac = Math.exp(-Math.pow(d - 1.5, 2) * 3.8) * Math.max(0, g1 * 0.9 - 0.15);
            sv = Math.max(sv, 128 + fac * 48);
          }
        }
      }
      const spb = clamp(Math.round(sv), 0, 255);
      const maxDx = step > 1 ? Math.min(step, tw - x) : 1;
      for (let dy = 0; dy < maxDy; dy++) {
        const rowOff = (y + dy) * tw;
        for (let dx = 0; dx < maxDx; dx++) {
          const di = rowOff + x + dx;
          gran1[di] = gr1;
          gran2[di] = gr2;
          spots[di] = spb;
        }
      }
    }
  }

  function buildSolAtlas(cfg) {
    const tw = cfg?.tw || DEFAULT_TW;
    const th = cfg?.th || DEFAULT_TH;
    const gran1 = new Uint8Array(tw * th);
    const gran2 = new Uint8Array(tw * th);
    const spots = new Uint8Array(tw * th);
    spots.fill(128);
    const atlas = { tw, th, gran1, gran2, spots, refined: Boolean(cfg?.lowPower), nextRow: 0 };
    for (let y = 0; y < th; y += 2) computeSolRow(atlas, y, 2, 2);
    return atlas;
  }

  // Real Pleiades (M45) 7 sisters normalized coords [x, y, magSize, color]
  const PLEIADES = [
    [ 0.00, -0.02, 1.45, '#e0f2fe'], // Alcyone (brightest!)
    [-0.26, -0.05, 1.05, '#bae6fd'], // Atlas
    [-0.29, -0.14, 0.72, '#93c5fd'], // Pleione
    [ 0.14,  0.14, 0.96, '#7dd3fc'], // Merope
    [ 0.18, -0.14, 1.02, '#bae6fd'], // Maia
    [ 0.28, -0.22, 0.88, '#93c5fd'], // Taygeta
    [ 0.29, -0.03, 1.08, '#bae6fd'], // Sister VII (27/17 Tau)
    [ 0.12, -0.26, 0.58, '#c7d2fe'], // Asterope
    [ 0.34, -0.12, 0.55, '#a5b4fc'], // Celaeno
  ];

  const BG_STARS = Array.from({ length: 24 }, (_, i) => ({
    x: hash3(i, 1, 7) * 0.84 + 0.08,
    y: hash3(i, 9, 3) * 0.84 + 0.08,
    r: 0.4 + hash3(i, 5, 11) * 0.9,
    p: hash3(i, 2, 13) * TWO_PI,
    c: i % 5 === 0 ? '#fde68a' : (i % 3 === 0 ? '#bae6fd' : '#e2e8f0'),
  }));

  const CELESTIAL_GRAD_MAX = 96;
  const GRAD_REF = 64;
  let cache = null;
  let initFailed = false;
  let gradCache = new WeakMap();

  function zeroCanvas(cv) {
    if (!cv) return;
    try { if (cv.width !== 0) cv.width = 0; if (cv.height !== 0) cv.height = 0; } catch (_) {}
  }

  function makeSphereBuf() {
    const cv = document.createElement('canvas');
    cv.width = SR;
    cv.height = SR;
    const ctx = cv.getContext && cv.getContext('2d');
    if (!ctx || typeof ctx.createImageData !== 'function' || typeof ctx.putImageData !== 'function') {
      zeroCanvas(cv);
      return null;
    }
    return { cv, ctx, img: ctx.createImageData(SR, SR), stamp: -1 };
  }

  function buildSphereLUT() {
    const half = SR * 0.5;
    const rad = half - 1.5;
    const pixIdx = [], nxArr = [], nyArr = [], nzArr = [];
    for (let y = 0; y < SR; y += 1) {
      const ny = (half - (y + 0.5)) / rad;
      for (let x = 0; x < SR; x += 1) {
        const nx = ((x + 0.5) - half) / rad;
        const r2 = nx * nx + ny * ny;
        if (r2 <= 1.0) {
          pixIdx.push((y * SR + x) * 4);
          nxArr.push(nx);
          nyArr.push(ny);
          nzArr.push(Math.sqrt(1.0 - r2));
        }
      }
    }
    return {
      count: pixIdx.length,
      pix: new Int32Array(pixIdx),
      nx: new Float32Array(nxArr),
      ny: new Float32Array(nyArr),
      nz: new Float32Array(nzArr),
    };
  }

  function ensureCache() {
    if (cache) return cache;
    if (initFailed || typeof document === 'undefined' || typeof document.createElement !== 'function') return null;
    try {
      const probe = document.createElement('canvas');
      probe.width = 2;
      probe.height = 2;
      const pctx = probe.getContext && probe.getContext('2d');
      const ok = Boolean(pctx && typeof pctx.getImageData === 'function' && typeof pctx.createImageData === 'function');
      zeroCanvas(probe);
      if (!ok) {
        initFailed = true;
        return null;
      }
      const cfg = getCelestialConfig();
      cache = {
        lowPower: cfg.lowPower,
        lut: null,
        terra: null,
        luna: null,
        sol: null,
        terraBuf: null,
        lunaBuf: null,
        solBuf: null,
        pendingTimers: new Set(),
        pendingIdles: new Set(),
      };
      return cache;
    } catch (_) {
      initFailed = true;
      return null;
    }
  }

  function scheduleAtlasRefinement(st, key, bufKey, rowFn, postFn) {
    const atlas = st && st[key];
    if (!atlas || atlas.refined || st.lowPower) return;
    const stepRows = () => {
      if (cache !== st || st[key] !== atlas || atlas.refined) return;
      const endRow = Math.min(atlas.th, atlas.nextRow + 16);
      for (let y = atlas.nextRow; y < endRow; y += 1) rowFn(atlas, y, 4, 1);
      atlas.nextRow = endRow;
      if (atlas.nextRow >= atlas.th) {
        atlas.refined = true;
        if (postFn) postFn(atlas);
        atlas.maskData = null;
        atlas.shelf = null;
        if (st[bufKey]) st[bufKey].stamp = -1;
        return;
      }
      queueNext();
    };
    const queueNext = () => {
      if (cache !== st || st[key] !== atlas || atlas.refined) return;
      if (typeof root.requestIdleCallback === 'function') {
        const id = root.requestIdleCallback(() => {
          st.pendingIdles.delete(id);
          stepRows();
        }, { timeout: 120 });
        st.pendingIdles.add(id);
      } else if (typeof root.setTimeout === 'function') {
        const id = root.setTimeout(() => {
          st.pendingTimers.delete(id);
          stepRows();
        }, 0);
        st.pendingTimers.add(id);
      }
    };
    if (!atlas._scheduled) {
      atlas._scheduled = true;
      queueNext();
    }
  }

  function ensureBody(st, key, buildAtlas, bufKey, rowFn, postFn) {
    const cfg = getCelestialConfig();
    if (!st[key]) st[key] = buildAtlas(cfg);
    if (!st[bufKey]) st[bufKey] = makeSphereBuf();
    if (!st[key] || !st[bufKey]) return null;
    if (!st.lut) st.lut = buildSphereLUT();
    if (!cfg.lowPower && rowFn) scheduleAtlasRefinement(st, key, bufKey, rowFn, postFn);
    return st[bufKey];
  }

  function releaseCelestial() {
    if (cache) {
      if (cache.pendingTimers) {
        for (const id of cache.pendingTimers) { try { root.clearTimeout?.(id); } catch (_) {} }
        cache.pendingTimers.clear();
      }
      if (cache.pendingIdles) {
        for (const id of cache.pendingIdles) { try { root.cancelIdleCallback?.(id); } catch (_) {} }
        cache.pendingIdles.clear();
      }
      zeroCanvas(cache.terraBuf?.cv);
      zeroCanvas(cache.lunaBuf?.cv);
      zeroCanvas(cache.solBuf?.cv);
    }
    cache = null;
    initFailed = false;
    gradCache = new WeakMap();
  }

  function getCtxGrad(ctx, key, builder, a, b, c) {
    let map = gradCache.get(ctx);
    if (!map) {
      map = new Map();
      gradCache.set(ctx, map);
    } else {
      const hit = map.get(key);
      if (hit !== undefined) {
        map.delete(key);
        map.set(key, hit);
        return hit;
      }
    }
    const g = builder(ctx, a, b, c);
    if (map.size >= CELESTIAL_GRAD_MAX) map.delete(map.keys().next().value);
    map.set(key, g);
    return g;
  }

  function fillScaledRadial(ctx, key, x, y, r, builder, a, b, c) {
    if (!(r > 0)) return;
    if (typeof ctx.scale === 'function' && typeof ctx.translate === 'function') {
      const sc = r / GRAD_REF;
      ctx.save();
      ctx.translate(x, y);
      ctx.scale(sc, sc);
      ctx.fillStyle = getCtxGrad(ctx, key, builder, a, b, c);
      ctx.beginPath();
      ctx.arc(0, 0, GRAD_REF, 0, TWO_PI);
      ctx.fill();
      ctx.restore();
      return;
    }
    ctx.fillStyle = getCtxGrad(ctx, `${key}|${Math.round(r)}`, builder, a, b, c);
    ctx.beginPath();
    ctx.arc(x, y, r, 0, TWO_PI);
    ctx.fill();
  }

  const TERRA_TILT = 23.44 * DEG;
  const TERRA_COS_T = Math.cos(TERRA_TILT);
  const TERRA_SIN_T = Math.sin(TERRA_TILT);
  const TERRA_SUN = norm3(-0.68, 0.36, 0.64);
  const TERRA_HALF = norm3(TERRA_SUN[0], TERRA_SUN[1], TERRA_SUN[2] + 1);

  function renderTerraBuf(st, t, frameKey) {
    const buf = ensureBody(st, 'terra', buildTerraAtlas, 'terraBuf', computeTerraRow, stampTerraCities);
    if (!buf) return null;
    if (buf.stamp === frameKey) return buf.cv;
    buf.stamp = frameKey;
    const d = buf.img.data;
    const { tw, th, albedo, clouds, lights } = st.terra;
    const { count, pix, nx, ny, nz } = st.lut;
    // West-to-east spin starting centered over the Atlantic/Americas/Europe/Africa.
    const rot = (-18 - t * 11) * DEG;
    const cloudShift = Math.round(t * 2.2 * (tw / 256)) % tw;
    const [lx, ly, lz] = TERRA_SUN;
    const [hx, hy, hz] = TERRA_HALF;

    for (let i = 0; i < count; i += 1) {
      const x0 = nx[i], y0 = ny[i], z0 = nz[i];
      const tx = x0 * TERRA_COS_T - y0 * TERRA_SIN_T;
      const ty = x0 * TERRA_SIN_T + y0 * TERRA_COS_T;
      const lon = Math.atan2(tx, z0) + rot;
      const lat = Math.asin(clamp(ty, -1, 1));
      const ux = clamp((((lon * INV_TWO_PI + 10.5) % 1) * tw) | 0, 0, tw - 1);
      const vy = clamp(((0.5 - lat * INV_PI) * th) | 0, 0, th - 1);
      const aIdx = vy * tw + ux;

      const r = albedo[aIdx * 4];
      const g = albedo[aIdx * 4 + 1];
      const b = albedo[aIdx * 4 + 2];
      const isLand = albedo[aIdx * 4 + 3] > 128;

      const ndl = x0 * lx + y0 * ly + z0 * lz;
      const diff = clamp(ndl * 1.15 + 0.06, 0, 1.12);
      const night = smoothstep(0.14, -0.20, ndl);

      const cu = ((ux - cloudShift) % tw + tw) % tw;
      const cA = clouds[vy * tw + cu] / 255;

      let spec = 0;
      if (!isLand && cA < 0.6 && ndl > 0.02) {
        const ndh = clamp(x0 * hx + y0 * hy + z0 * hz, 0, 1);
        spec = Math.pow(ndh, 28) * 0.72 * (1 - cA);
      }

      const sr = lerp(r, 246, cA);
      const sg = lerp(g, 250, cA);
      const sb = lerp(b, 255, cA);
      const twi = Math.exp(-Math.pow((ndl - 0.02) / 0.10, 2)) * 0.18;

      let fr = sr * diff + spec * 255 + twi * 210 + sr * 0.035;
      let fg = sg * diff + spec * 245 + twi * 95 + sg * 0.05;
      let fb = sb * diff + spec * 230 + twi * 35 + sb * 0.095;

      if (night > 0.05) {
        const lv = lights[aIdx] / 255;
        if (lv > 0.02) {
          const cl = lv * night * 1.5 * (1 - cA * 0.65);
          fr += cl * 255;
          fg += cl * 204;
          fb += cl * 102;
        }
      }

      const rim = Math.pow(1 - z0, 2.8);
      const rimLit = clamp(ndl * 0.85 + 0.55, 0.12, 1.25) * 0.88;
      fr += rim * rimLit * 78;
      fg += rim * rimLit * 172;
      fb += rim * rimLit * 255;

      const p = pix[i];
      d[p] = clamp(fr, 0, 255);
      d[p + 1] = clamp(fg, 0, 255);
      d[p + 2] = clamp(fb, 0, 255);
      d[p + 3] = Math.round(smoothstep(0.0, 0.13, z0) * 255);
    }
    buf.ctx.putImageData(buf.img, 0, 0);
    return buf.cv;
  }

  const LUNA_TILT = 6.68 * DEG;
  const LUNA_COS_T = Math.cos(LUNA_TILT);
  const LUNA_SIN_T = Math.sin(LUNA_TILT);
  const LUNA_SUN = norm3(Math.sin(142 * DEG), 0.18, -Math.cos(142 * DEG));

  function renderLunaBuf(st, t, frameKey) {
    const buf = ensureBody(st, 'luna', buildLunaAtlas, 'lunaBuf', computeLunaRow);
    if (!buf) return null;
    if (buf.stamp === frameKey) return buf.cv;
    buf.stamp = frameKey;
    const d = buf.img.data;
    const { tw, th, albedo, height } = st.luna;
    const { count, pix, nx, ny, nz } = st.lut;

    // Authentic tidal optical libration (±7.9° lon, ±6.7° lat).
    const libLon = Math.sin(t * 0.38) * 7.9 * DEG;
    const libLat = Math.cos(t * 0.29) * 6.7 * DEG;
    const cosLL = Math.cos(libLat), sinLL = Math.sin(libLat);
    const [lx, ly, lz] = LUNA_SUN;

    for (let i = 0; i < count; i += 1) {
      const x0 = nx[i], y0 = ny[i], z0 = nz[i];
      const tx = x0 * LUNA_COS_T - y0 * LUNA_SIN_T;
      const ty0 = x0 * LUNA_SIN_T + y0 * LUNA_COS_T;
      const ty = ty0 * cosLL - z0 * sinLL;
      const tz = ty0 * sinLL + z0 * cosLL;

      const lon = Math.atan2(tx, tz) + libLon;
      const lat = Math.asin(clamp(ty, -1, 1));
      const ux = clamp((((lon * INV_TWO_PI + 10.5) % 1) * tw) | 0, 0, tw - 1);
      const vy = clamp(((0.5 - lat * INV_PI) * th) | 0, 0, th - 1);
      const aIdx = vy * tw + ux;

      const alb = albedo[aIdx];
      const hL = height[vy * tw + ((ux - 1 + tw) % tw)];
      const hR = height[vy * tw + ((ux + 1) % tw)];
      const hU = height[clamp(vy - 1, 0, th - 1) * tw + ux];
      const hD = height[clamp(vy + 1, 0, th - 1) * tw + ux];
      const bump = ((hR - hL) * lx + (hU - hD) * ly) * 0.0085;

      const ndl = x0 * lx + y0 * ly + z0 * lz;
      const mu = clamp(ndl + bump * (1 - Math.abs(ndl) * 0.7), -1, 1);
      const lit = mu > 0 ? (mu / (mu + z0 * 0.58 + 0.08)) * 1.48 : 0;

      const r = alb;
      const g = alb * 0.99;
      const b = alb * 0.96;
      const dark = 1 - clamp(lit, 0, 1);
      const p = pix[i];
      d[p] = clamp(r * lit + (r * 0.52 + 24) * 0.14 * dark, 0, 255);
      d[p + 1] = clamp(g * lit + (g * 0.64 + 34) * 0.14 * dark, 0, 255);
      d[p + 2] = clamp(b * lit + (b * 0.88 + 56) * 0.14 * dark, 0, 255);
      d[p + 3] = Math.round(smoothstep(0.0, 0.14, z0) * 255);
    }
    buf.ctx.putImageData(buf.img, 0, 0);
    return buf.cv;
  }

  const SOL_TILT = 7.25 * DEG;
  const SOL_COS_T = Math.cos(SOL_TILT);
  const SOL_SIN_T = Math.sin(SOL_TILT);

  function renderSolBuf(st, t, frameKey) {
    const buf = ensureBody(st, 'sol', buildSolAtlas, 'solBuf', computeSolRow);
    if (!buf) return null;
    if (buf.stamp === frameKey) return buf.cv;
    buf.stamp = frameKey;
    const d = buf.img.data;
    const { tw, th, gran1, gran2, spots } = st.sol;
    const { count, pix, nx, ny, nz } = st.lut;

    for (let i = 0; i < count; i += 1) {
      const x0 = nx[i], y0 = ny[i], z0 = nz[i];
      const tx = x0 * SOL_COS_T - y0 * SOL_SIN_T;
      const ty = x0 * SOL_SIN_T + y0 * SOL_COS_T;
      const lat = Math.asin(clamp(ty, -1, 1));
      const omega = 0.22 * (1 - 0.27 * ty * ty);
      const lon = Math.atan2(tx, z0) - t * omega;
      const u1 = clamp((((lon * INV_TWO_PI + 10.5) % 1) * tw) | 0, 0, tw - 1);
      const u2 = clamp((((lon * INV_TWO_PI + 10.5 - t * 0.015) % 1) * tw) | 0, 0, tw - 1);
      const vy = clamp(((0.5 - lat * INV_PI) * th) | 0, 0, th - 1);

      const g = (gran1[vy * tw + u1] * 0.62 + gran2[vy * tw + u2] * 0.38) / 255;
      const sp = spots[vy * tw + u1] / 255;
      const mu = z0;
      const limb = 0.28 + 0.72 * Math.pow(mu, 0.62);
      const temp = clamp(limb * (0.78 + g * 0.38) + (sp - 0.5) * 0.58, 0.08, 1.32);

      let r = clamp(90 + temp * 215, 0, 255);
      let gCol = clamp(Math.pow(temp, 1.35) * 238, 0, 255);
      let b = clamp(Math.pow(Math.max(0, temp - 0.28), 1.9) * 245, 0, 255);
      const rim = Math.pow(1 - mu, 4.2);
      r += rim * 190;
      gCol += rim * 95;
      b += rim * 25;

      const p = pix[i];
      d[p] = clamp(r, 0, 255);
      d[p + 1] = clamp(gCol, 0, 255);
      d[p + 2] = clamp(b, 0, 255);
      d[p + 3] = Math.round(smoothstep(0.0, 0.14, z0) * 255);
    }
    buf.ctx.putImageData(buf.img, 0, 0);
    return buf.cv;
  }

  const SOL_LOOPS = [
    [-0.62, 0.05, 0.24, 0.27,  0.04],
    [ 2.35, 0.04, 0.21, 0.23, -0.04],
    [ 0.88, 0.06, 0.17, 0.18,  0.03],
  ];
  const SOL_INNER_PLANETS = [
    { frac: 0.00, spd: 2.55, sz: 0.019, col: '#cbd5e1', hi: '#f8fafc', lo: '#475569', glow: 'rgba(203,213,225,0.55)', p: 2.1 },
    { frac: 0.33, spd: 1.58, sz: 0.025, col: '#fde68a', hi: '#fffbeb', lo: '#b45309', glow: 'rgba(253,224,71,0.62)',  p: 4.9 },
    { frac: 0.67, spd: 1.12, sz: 0.027, col: '#38bdf8', hi: '#e0f2fe', lo: '#0369a1', glow: 'rgba(56,189,248,0.72)',  p: 0.35 },
    { frac: 1.00, spd: 0.74, sz: 0.021, col: '#fb7185', hi: '#ffe4e6', lo: '#9f1239', glow: 'rgba(251,113,133,0.68)', p: 1.25 },
  ];
  const ASTRA_NEBULA = [
    [ 0.00,  0.02, 0.36, [56, 189, 248], 0.34],
    [-0.14,  0.01, 0.27, [96, 165, 250], 0.26],
    [ 0.14, -0.02, 0.29, [129, 140, 248], 0.26],
    [ 0.11,  0.14, 0.24, [56, 189, 248], 0.24],
    [ 0.17, -0.14, 0.22, [165, 180, 252], 0.18],
  ];
  const tmpMoonPt = { x: 0, y: 0, z: 0 };
  const tmpOrbitPt = { x: 0, y: 0, z: 0 };
  const solFrontPts = [
    { idx: 0, r: 0, x: 0, y: 0, z: 0 },
    { idx: 0, r: 0, x: 0, y: 0, z: 0 },
    { idx: 0, r: 0, x: 0, y: 0, z: 0 },
    { idx: 0, r: 0, x: 0, y: 0, z: 0 },
  ];

  function projectOrbitInto(out, cx, cy, rx, theta, tiltX, tiltZ) {
    const x0 = rx * Math.cos(theta), y0 = rx * Math.sin(theta);
    const y1 = y0 * Math.cos(tiltX), z1 = y0 * Math.sin(tiltX);
    out.x = cx + x0 * Math.cos(tiltZ) - y1 * Math.sin(tiltZ);
    out.y = cy + x0 * Math.sin(tiltZ) + y1 * Math.cos(tiltZ);
    out.z = z1;
    return out;
  }

  function buildVoidGrad(ctx, s, isLight) {
    const c = s * 0.5;
    const vg = ctx.createRadialGradient(c, c, s * 0.05, c, c, s * 0.56);
    vg.addColorStop(0, isLight ? '#101626' : '#0a0f1c');
    vg.addColorStop(0.8, isLight ? '#090c14' : '#05070d');
    vg.addColorStop(1, isLight ? '#060910' : '#04060b');
    return vg;
  }
  function buildStarHaloGrad(ctx, glowCol, b) {
    const h = ctx.createRadialGradient(0, 0, 0, 0, 0, GRAD_REF);
    h.addColorStop(0, `rgba(255,255,255,${clamp(0.95 * b, 0, 1)})`);
    h.addColorStop(0.22, glowCol);
    h.addColorStop(0.58, 'rgba(56,189,248,0.12)');
    h.addColorStop(1, 'rgba(56,189,248,0)');
    return h;
  }
  function buildSpikeGrad(ctx) {
    const sg = ctx.createLinearGradient(-GRAD_REF, 0, GRAD_REF, 0);
    sg.addColorStop(0, 'rgba(186,230,253,0)');
    sg.addColorStop(0.35, 'rgba(186,230,253,0.42)');
    sg.addColorStop(0.5, 'rgba(255,255,255,0.96)');
    sg.addColorStop(0.65, 'rgba(186,230,253,0.42)');
    sg.addColorStop(1, 'rgba(186,230,253,0)');
    return sg;
  }
  function buildSolCoronaGrad(ctx, innerFrac, b) {
    const cg = ctx.createRadialGradient(0, 0, GRAD_REF * innerFrac, 0, 0, GRAD_REF);
    cg.addColorStop(0, `rgba(251,191,36,${clamp(0.76 * b, 0, 1)})`);
    cg.addColorStop(0.42, `rgba(249,115,22,${clamp(0.28 * b, 0, 1)})`);
    cg.addColorStop(0.78, `rgba(234,88,12,${clamp(0.08 * b, 0, 1)})`);
    cg.addColorStop(1, 'rgba(0,0,0,0)');
    return cg;
  }
  function buildSolStreamerGrad(ctx, x0, x1) {
    const sg = ctx.createLinearGradient(x0, 0, x1, 0);
    sg.addColorStop(0, 'rgba(253,224,71,0.22)');
    sg.addColorStop(1, 'rgba(255,255,255,0)');
    return sg;
  }
  function buildSolPromGrad(ctx, r0, r1) {
    const pg = ctx.createRadialGradient(0, 0, r0, 0, 0, r1);
    pg.addColorStop(0, 'rgba(255,224,140,0.88)');
    pg.addColorStop(0.5, 'rgba(249,115,22,0.46)');
    pg.addColorStop(1, 'rgba(234,88,12,0)');
    return pg;
  }
  function buildMiniMoonShadowGrad(ctx) {
    const sg = ctx.createRadialGradient(0, 0, GRAD_REF * (0.4 / 1.55), 0, 0, GRAD_REF);
    sg.addColorStop(0, 'rgba(2, 6, 18, 0.52)');
    sg.addColorStop(1, 'rgba(2, 6, 18, 0)');
    return sg;
  }
  function buildMiniMoonBodyGrad(ctx) {
    const mg = ctx.createRadialGradient(-GRAD_REF * 0.32, -GRAD_REF * 0.28, GRAD_REF * 0.08, 0, 0, GRAD_REF);
    mg.addColorStop(0, '#f8fafc');
    mg.addColorStop(0.58, '#94a3b8');
    mg.addColorStop(1, '#1e293b');
    return mg;
  }
  function buildTerraHaloGrad(ctx, b) {
    const halo = ctx.createRadialGradient(0, 0, GRAD_REF * (0.330 * 0.84 / 0.455), 0, 0, GRAD_REF);
    halo.addColorStop(0, `rgba(96,165,250,${clamp(0.52 * b, 0, 1)})`);
    halo.addColorStop(0.65, `rgba(59,130,246,${clamp(0.14 * b, 0, 1)})`);
    halo.addColorStop(1, 'rgba(59,130,246,0)');
    return halo;
  }
  function buildSolPlanetHaloGrad(ctx, innerCol, outerCol) {
    const hg = ctx.createRadialGradient(0, 0, GRAD_REF * (0.55 / 1.85), 0, 0, GRAD_REF);
    hg.addColorStop(0, innerCol);
    hg.addColorStop(1, outerCol);
    return hg;
  }
  function buildSolPlanetBodyGrad(ctx, pl) {
    const pg = ctx.createRadialGradient(GRAD_REF * 0.36, 0, GRAD_REF * 0.08, 0, 0, GRAD_REF);
    pg.addColorStop(0, pl.hi);
    pg.addColorStop(0.55, pl.col);
    pg.addColorStop(1, pl.lo);
    return pg;
  }
  function buildLunaHaloGrad(ctx, b) {
    const halo = ctx.createRadialGradient(0, 0, GRAD_REF * (0.342 * 0.84 / 0.44), 0, 0, GRAD_REF);
    halo.addColorStop(0, `rgba(203,213,225,${clamp(0.28 * b, 0, 1)})`);
    halo.addColorStop(1, 'rgba(148,163,184,0)');
    return halo;
  }
  function buildEarthriseHaloGrad(ctx, b) {
    const eh = ctx.createRadialGradient(0, 0, GRAD_REF * (0.72 / 1.55), 0, 0, GRAD_REF);
    eh.addColorStop(0, `rgba(96,165,250,${clamp(0.58 * b, 0, 1)})`);
    eh.addColorStop(1, 'rgba(59,130,246,0)');
    return eh;
  }
  function buildNebulaGrad(ctx, col, al, b) {
    const gr = ctx.createRadialGradient(0, 0, 0, 0, 0, GRAD_REF);
    gr.addColorStop(0, rgbA(col, al * b));
    gr.addColorStop(0.55, rgbA(col, al * 0.35 * b));
    gr.addColorStop(1, rgbA(col, 0));
    return gr;
  }
  function buildVeilGrad(ctx, b) {
    const rGrad = ctx.createRadialGradient(0, 0, 0, 0, 0, GRAD_REF);
    rGrad.addColorStop(0, `rgba(125,211,252,${clamp(0.24 * b, 0, 0.5)})`);
    rGrad.addColorStop(0.55, `rgba(56,189,248,${clamp(0.10 * b, 0, 0.25)})`);
    rGrad.addColorStop(1, 'rgba(56,189,248,0)');
    return rGrad;
  }

  function drawOrbitHalf(ctx, cx, cy, rx, tiltX, tiltZ, col, lw, alpha, isFront) {
    const steps = rx <= 14 ? 20 : 38;
    const cosX = Math.cos(tiltX), sinX = Math.sin(tiltX);
    const cosZ = Math.cos(tiltZ), sinZ = Math.sin(tiltZ);
    ctx.save();
    ctx.beginPath();
    let px = 0, py = 0, pz = 0;
    for (let k = 0; k <= steps; k += 1) {
      const a = (k / steps) * TWO_PI;
      const x0 = rx * Math.cos(a), y0 = rx * Math.sin(a);
      const y1 = y0 * cosX, z1 = y0 * sinX;
      const sx = cx + x0 * cosZ - y1 * sinZ;
      const sy = cy + x0 * sinZ + y1 * cosZ;
      if (k > 0 && (isFront ? (pz + z1) >= 0 : (pz + z1) < 0)) {
        ctx.moveTo(px, py);
        ctx.lineTo(sx, sy);
      }
      px = sx; py = sy; pz = z1;
    }
    ctx.strokeStyle = rgbA(col, alpha);
    ctx.lineWidth = lw;
    ctx.lineCap = 'round';
    ctx.stroke();
    ctx.restore();
  }

  function drawDiffractionStar(ctx, cx, cy, r, spikes, rot, coreCol, glowCol, b, bKey, lBit) {
    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(rot);
    fillScaledRadial(ctx, `sh|${lBit}|${bKey}|${glowCol}`, 0, 0, r * 1.15, buildStarHaloGrad, glowCol, b);

    ctx.globalCompositeOperation = 'lighter';
    const sg = getCtxGrad(ctx, 'sp', buildSpikeGrad);
    const canScale = typeof ctx.scale === 'function';
    for (let i = 0; i < spikes; i += 1) {
      ctx.save();
      ctx.rotate((i * Math.PI) / spikes);
      const len = r * (i % 2 === 0 || spikes === 3 ? 1.0 : 0.68);
      const w = Math.max(0.5, r * 0.075);
      if (canScale && len > 0) ctx.scale(len / GRAD_REF, 1);
      const span = canScale ? GRAD_REF : len;
      ctx.fillStyle = sg;
      ctx.beginPath();
      ctx.moveTo(-span, 0);
      ctx.quadraticCurveTo(0, -w, span, 0);
      ctx.quadraticCurveTo(0, w, -span, 0);
      ctx.fill();
      ctx.restore();
    }
    ctx.fillStyle = coreCol;
    ctx.beginPath(); ctx.arc(0, 0, Math.max(1.0, r * 0.22), 0, TWO_PI); ctx.fill();
    ctx.restore();
  }

  function drawBoundedSolCorona(ctx, cx, cy, r, s, sKey, t, b, bKey, lBit) {
    ctx.save();
    ctx.globalCompositeOperation = 'lighter';
    const cR = Math.min(r * 1.46, s * 0.458);
    const innerFrac = clamp((r * 0.76) / Math.max(0.001, cR), 0, 0.99);
    fillScaledRadial(ctx, `sc|${lBit}|${bKey}|${Math.round(innerFrac * 20)}`, cx, cy, cR, buildSolCoronaGrad, innerFrac, b);

    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(SOL_TILT + Math.sin(t * 0.3) * 0.04);
    for (let i = 0; i < 6; i += 1) {
      const ang = (i * TWO_PI) / 6 + (i % 2 ? 0.14 : 0);
      const eq = 0.72 + 0.36 * Math.abs(Math.cos(ang));
      const len = Math.min(r * 1.32 * eq, s * 0.445);
      ctx.save();
      ctx.rotate(ang);
      ctx.fillStyle = getCtxGrad(ctx, `ss|${sKey}|${i}`, buildSolStreamerGrad, r * 0.86, len);
      ctx.beginPath();
      ctx.moveTo(r * 0.84, -r * 0.20);
      ctx.quadraticCurveTo(r * 1.12, 0, len, 0);
      ctx.quadraticCurveTo(r * 1.12, 0, r * 0.84, r * 0.20);
      ctx.fill();
      ctx.restore();
    }
    ctx.restore();

    for (let i = 0; i < SOL_LOOPS.length; i += 1) {
      const lp = SOL_LOOPS[i];
      const ang = lp[0] + t * lp[1];
      const span = lp[2], lpH = lp[3], skew = lp[4];
      const pulse = 0.88 + 0.14 * Math.sin(t * 1.9 + i * 2.1);
      const a1 = ang - span * 0.5, a2 = ang + span * 0.5;
      const midX = cx + Math.cos(ang) * r * 0.96;
      const midY = cy + Math.sin(ang) * r * 0.96;
      const x1 = cx + Math.cos(a1) * r * 0.96 - midX, y1 = cy + Math.sin(a1) * r * 0.96 - midY;
      const x2 = cx + Math.cos(a2) * r * 0.96 - midX, y2 = cy + Math.sin(a2) * r * 0.96 - midY;
      const archR = Math.min(r * (1 + lpH * pulse), s * 0.445);
      const cpx = cx + Math.cos(ang + skew) * archR - midX;
      const cpy = cy + Math.sin(ang + skew) * archR - midY;
      ctx.save();
      ctx.translate(midX, midY);
      ctx.lineCap = 'round';
      ctx.strokeStyle = getCtxGrad(ctx, `sl|${sKey}|${i}`, buildSolPromGrad, r * 0.02, r * (lpH * 0.95 + span * 0.6));
      ctx.lineWidth = Math.max(1.1, r * 0.13);
      ctx.globalAlpha = 0.40;
      ctx.beginPath(); ctx.moveTo(x1, y1); ctx.quadraticCurveTo(cpx, cpy, x2, y2); ctx.stroke();
      ctx.lineWidth = Math.max(0.55, r * 0.044);
      ctx.globalAlpha = 0.88;
      ctx.beginPath(); ctx.moveTo(x1, y1); ctx.quadraticCurveTo(cpx, cpy, x2, y2); ctx.stroke();
      ctx.restore();
    }
    ctx.restore();
  }

  function drawTerraMiniMoon(ctx, s, orbitR, isTiny, pt) {
    const depth = (pt.z / orbitR + 1) * 0.5;
    const mr = Math.max(isTiny ? 1.55 : 2.0, s * 0.064 * (0.84 + 0.32 * depth));
    if (pt.z >= 0) {
      fillScaledRadial(ctx, 'tms', pt.x + mr * 0.14, pt.y + mr * 0.16, mr * 1.55, buildMiniMoonShadowGrad);
    }
    fillScaledRadial(ctx, 'tmb', pt.x, pt.y, mr, buildMiniMoonBodyGrad);
  }

  function drawSolInnerPlanet(ctx, cx, cy, s, isTiny, plIdx, pl, plR, x, y, z) {
    const depth = (z / plR + 1) * 0.5;
    const pr = Math.max(isTiny ? 1.0 : 1.15, s * pl.sz * (0.86 + 0.26 * depth));
    if (z >= 0) {
      fillScaledRadial(ctx, 'sphf', x, y, pr * 1.85, buildSolPlanetHaloGrad, 'rgba(62, 16, 0, 0.38)', 'rgba(62, 16, 0, 0)');
    } else {
      fillScaledRadial(ctx, `sphb|${plIdx}`, x, y, pr * 1.85, buildSolPlanetHaloGrad, pl.glow, 'rgba(0, 0, 0, 0)');
    }
    if (pr >= 2.2 && typeof ctx.scale === 'function' && typeof ctx.translate === 'function') {
      ctx.save();
      ctx.translate(x, y);
      ctx.rotate(Math.atan2(cy - y, cx - x));
      ctx.scale(pr / GRAD_REF, pr / GRAD_REF);
      ctx.fillStyle = getCtxGrad(ctx, `spb|${plIdx}`, buildSolPlanetBodyGrad, pl);
      ctx.beginPath(); ctx.arc(0, 0, GRAD_REF, 0, TWO_PI); ctx.fill();
      ctx.restore();
    } else {
      ctx.fillStyle = pl.col;
      ctx.beginPath(); ctx.arc(x, y, pr, 0, TWO_PI); ctx.fill();
    }
  }

  function drawCelestial(ctx, s, bodyKey, sharedT, orbitT, isLight, bright) {
    const pal = BODY_COLORS[bodyKey];
    if (!pal || !ctx || typeof ctx.createRadialGradient !== 'function') return false;
    let st = ensureCache();
    if (!st) return false;

    const cfg = getCelestialConfig();
    if (Boolean(st.lowPower) !== cfg.lowPower) {
      releaseCelestial();
      st = ensureCache();
      if (!st) return false;
    }

    const b = clamp(Number(bright) > 0 ? Number(bright) : 1, 0.2, 2.0);
    const bKey = Math.round(b * 20);
    const lBit = isLight ? 1 : 0;
    const sKey = Math.max(12, Math.round(s / 4) * 4);
    const c1 = liftRgbInto(tmpC1, pal[0], b);
    const c2 = liftRgbInto(tmpC2, pal[1], b);
    const cx = s * 0.5, cy = s * 0.5;
    const isTiny = s <= 22;
    const rawSphere = Number.isFinite(sharedT) ? sharedT : 0;
    const rawOrb = Number.isFinite(orbitT) ? orbitT : rawSphere;
    const tSphere = cfg.lowPower ? 0 : rawSphere;
    const tOrb = cfg.lowPower ? 0 : rawOrb;
    const frameKey = cfg.frameHz > 0 ? Math.floor(tSphere * cfg.frameHz) : 0;

    // Floating void housing (whisper hairline, locked to exact 0.93s elemental footprint).
    const pad = s * 0.035;
    ctx.save();
    roundRectPath(ctx, pad, pad, s - pad * 2, s - pad * 2, s * 0.20);
    ctx.fillStyle = getCtxGrad(ctx, `v|${sKey}|${lBit}`, buildVoidGrad, sKey, isLight);
    ctx.fill();
    ctx.lineWidth = Math.max(0.75, s * 0.011);
    ctx.strokeStyle = rgbA(c1, (isLight ? 0.30 : 0.20) * b);
    ctx.stroke();
    ctx.restore();

    ctx.save();
    roundRectPath(ctx, s * 0.042, s * 0.042, s * 0.916, s * 0.916, s * 0.19);
    ctx.clip();

    if (s >= 26) {
      ctx.save();
      for (let i = 0; i < BG_STARS.length; i += 1) {
        const star = BG_STARS[i];
        const tw = 0.55 + 0.45 * Math.sin(tSphere * 2.1 + star.p);
        ctx.globalAlpha = 0.55 * tw * (star.r > 0.9 ? 0.9 : 0.55);
        ctx.fillStyle = star.c;
        ctx.beginPath();
        ctx.arc(star.x * s, star.y * s, Math.max(0.45, star.r * s * 0.0085), 0, TWO_PI);
        ctx.fill();
      }
      ctx.restore();
    }

    if (bodyKey === 'terra') {
      const baseR = s * 0.330;
      const orbitR = s * 0.428;
      const tiltX = 1.16, tiltZ = -0.44;
      projectOrbitInto(tmpMoonPt, cx, cy, orbitR, tOrb * 0.92 + 0.65, tiltX, tiltZ);

      drawOrbitHalf(ctx, cx, cy, orbitR, tiltX, tiltZ, c2, Math.max(0.5, s * 0.010), isTiny ? 0.18 : 0.24, false);
      if (tmpMoonPt.z < 0) drawTerraMiniMoon(ctx, s, orbitR, isTiny, tmpMoonPt);

      fillScaledRadial(ctx, `th|${lBit}|${bKey}`, cx, cy, s * 0.455, buildTerraHaloGrad, b);
      const terraCv = renderTerraBuf(st, tSphere, frameKey);
      if (terraCv) ctx.drawImage(terraCv, cx - baseR, cy - baseR, baseR * 2, baseR * 2);
      drawOrbitHalf(ctx, cx, cy, orbitR, tiltX, tiltZ, c2, Math.max(0.55, s * 0.011), isTiny ? 0.42 : 0.56, true);
      if (tmpMoonPt.z >= 0) drawTerraMiniMoon(ctx, s, orbitR, isTiny, tmpMoonPt);

    } else if (bodyKey === 'sol') {
      const baseR = s * 0.305;
      const tiltX = 1.18, tiltZ = -0.34;
      const r0 = s * 0.352, rMax = s * 0.454;
      const startIdx = isTiny ? 1 : 0;
      let frontCount = 0;
      for (let i = startIdx; i < SOL_INNER_PLANETS.length; i += 1) {
        const pl = SOL_INNER_PLANETS[i];
        const plR = lerp(r0, rMax, pl.frac);
        drawOrbitHalf(ctx, cx, cy, plR, tiltX, tiltZ, c1, Math.max(0.4, s * 0.0075), isTiny ? 0.14 : 0.18, false);
        projectOrbitInto(tmpOrbitPt, cx, cy, plR, tOrb * pl.spd + pl.p, tiltX, tiltZ);
        if (tmpOrbitPt.z < 0) {
          drawSolInnerPlanet(ctx, cx, cy, s, isTiny, i, pl, plR, tmpOrbitPt.x, tmpOrbitPt.y, tmpOrbitPt.z);
        } else {
          const slot = solFrontPts[frontCount];
          slot.idx = i; slot.r = plR; slot.x = tmpOrbitPt.x; slot.y = tmpOrbitPt.y; slot.z = tmpOrbitPt.z;
          frontCount += 1;
        }
      }

      drawBoundedSolCorona(ctx, cx, cy, baseR, s, sKey, tSphere, b, bKey, lBit);
      const solCv = renderSolBuf(st, tSphere, frameKey);
      if (solCv) ctx.drawImage(solCv, cx - baseR, cy - baseR, baseR * 2, baseR * 2);
      for (let i = startIdx; i < SOL_INNER_PLANETS.length; i += 1) {
        drawOrbitHalf(ctx, cx, cy, lerp(r0, rMax, SOL_INNER_PLANETS[i].frac), tiltX, tiltZ, c1, Math.max(0.45, s * 0.008), isTiny ? 0.28 : 0.34, true);
      }
      for (let i = 0; i < frontCount; i += 1) {
        const slot = solFrontPts[i];
        drawSolInnerPlanet(ctx, cx, cy, s, isTiny, slot.idx, SOL_INNER_PLANETS[slot.idx], slot.r, slot.x, slot.y, slot.z);
      }

    } else if (bodyKey === 'luna') {
      const baseR = s * 0.342;
      const bx = cx - s * 0.028;
      const by = cy + s * 0.028;
      fillScaledRadial(ctx, `lh|${lBit}|${bKey}`, bx, by, s * 0.44, buildLunaHaloGrad, b);

      // Live distant Earthrise tucked in the upper-right sky pocket.
      const ex = cx + s * 0.295;
      const ey = cy - s * 0.295;
      const er = Math.max(isTiny ? 1.9 : 2.2, s * 0.076);
      fillScaledRadial(ctx, `eh|${lBit}|${bKey}`, ex, ey, er * 1.55, buildEarthriseHaloGrad, b);
      const terraCv = renderTerraBuf(st, tSphere, frameKey);
      if (terraCv) ctx.drawImage(terraCv, ex - er, ey - er, er * 2, er * 2);

      const lunaCv = renderLunaBuf(st, tSphere, frameKey);
      if (lunaCv) ctx.drawImage(lunaCv, bx - baseR, by - baseR, baseR * 2, baseR * 2);

    } else if (bodyKey === 'astra') {
      ctx.save();
      ctx.globalCompositeOperation = 'lighter';
      for (let i = 0; i < ASTRA_NEBULA.length; i += 1) {
        const item = ASTRA_NEBULA[i];
        const gx = cx + item[0] * s + Math.sin(tSphere * 0.42 + i * 1.7) * s * 0.014;
        const gy = cy + item[1] * s + Math.cos(tSphere * 0.36 + i * 2.1) * s * 0.012;
        const grR = Math.min(item[2] * s, Math.max(s * 0.08, s * 0.462 - Math.hypot(gx - cx, gy - cy)));
        fillScaledRadial(ctx, `an|${i}|${lBit}|${bKey}`, gx, gy, grR, buildNebulaGrad, item[3], item[4], b);
      }
      ctx.restore();

      const spread = 1.12;
      const yShift = s * 0.068 * spread;
      const xShift = -s * 0.018 * spread;
      if (s >= 28) {
        ctx.save();
        ctx.globalCompositeOperation = 'lighter';
        for (let i = 0; i < 7; i += 1) {
          const item = PLEIADES[i];
          const sx = cx + xShift + item[0] * s * spread;
          const sy = cy + yShift + item[1] * s * spread;
          const vr = Math.min(s * 0.16 * item[2], Math.max(s * 0.05, s * 0.46 - Math.hypot(sx - cx, sy - cy)));
          fillScaledRadial(ctx, `av|${lBit}|${bKey}`, sx, sy, vr, buildVeilGrad, b);
        }
        ctx.restore();
      }
      const count = isTiny ? 6 : PLEIADES.length;
      for (let i = 0; i < count; i += 1) {
        const item = PLEIADES[i];
        const sx = cx + xShift + item[0] * s * spread;
        const sy = cy + yShift + item[1] * s * spread;
        const tw = 0.92 + 0.10 * Math.sin(tOrb * 2.4 + i * 1.3);
        const sr = s * (isTiny ? 0.145 : 0.128) * item[2] * tw;
        drawDiffractionStar(ctx, sx, sy, sr, item[2] >= 1.0 ? 3 : 2, tOrb * 0.07 + i * 0.22, item[3], 'rgba(56,189,248,0.58)', b, bKey, lBit);
      }
    }

    ctx.restore();
    return true;
  }

  function drawCelestialPublic(ctx, keyOrSize, sizeOrKey, t, lightOrOrbit, brightOrLight, maybeBright) {
    if (typeof keyOrSize === 'number') {
      return drawCelestial(ctx, keyOrSize, sizeOrKey, t, lightOrOrbit, brightOrLight, maybeBright);
    }
    return drawCelestial(ctx, sizeOrKey, keyOrSize, t, t, lightOrOrbit, brightOrLight);
  }

  const isInitialized = () => Boolean(cache && (cache.terra || cache.luna || cache.sol));
  const getCelestialStats = () => ({
    loaded: true,
    initialized: isInitialized(),
    cacheReady: Boolean(cache),
    lut: Boolean(cache?.lut),
    terra: Boolean(cache?.terra),
    luna: Boolean(cache?.luna),
    sol: Boolean(cache?.sol),
    buffers: (cache?.terraBuf ? 1 : 0) + (cache?.lunaBuf ? 1 : 0) + (cache?.solBuf ? 1 : 0),
  });

  N._graphCelestial = {
    draw: drawCelestial,
    isInitialized,
    release: releaseCelestial,
    getStats: getCelestialStats,
  };
  N.celestial = {
    draw: drawCelestialPublic,
    isInitialized,
    release: releaseCelestial,
    getStats: getCelestialStats,
  };
  N._celestialLoaded = true;
})(window);
