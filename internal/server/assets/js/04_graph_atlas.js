(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    LA_TEX_STORAGE_KEY, LA_POOLS_STORAGE_KEY, LA_POOLS_CHANNEL_NAME, cachedLivingAtlases, isGhostBucket,
    normalizeGraphBgTexture, normalizeGraphBgTheme, normalizeGraphStatePools, rgbA,
  } = G;

  const LA_CELL_W = 5;
  const LA_CELL_H = 7;
  const LA_BINS = 8;
  const LA_RAMP = ' .:-+=o*#@';
  const LA_FONT5X7 = {
    ' ': ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    '.': ['.....', '.....', '.....', '.....', '.....', '..#..', '.....'],
    ':': ['.....', '.....', '..#..', '.....', '.....', '..#..', '.....'],
    '-': ['.....', '.....', '.....', '.###.', '.....', '.....', '.....'],
    '+': ['.....', '.....', '..#..', '.###.', '..#..', '.....', '.....'],
    '=': ['.....', '.....', '.###.', '.....', '.###.', '.....', '.....'],
    'o': ['.....', '.....', '..##.', '.#..#', '.#..#', '..##.', '.....'],
    '*': ['.....', '..#..', '#.#.#', '.###.', '#.#.#', '..#..', '.....'],
    '#': ['.....', '.#.#.', '#####', '.#.#.', '#####', '.#.#.', '.....'],
    '@': ['..##.', '.#..#', '.#.##', '.#.##', '.#...', '..###', '.....'],
  };
  const LA_WEIGHTS = [[1.55, 3], [3.4, 6], [3.5, 10], [3.6, 14]];
  const LA_THEMES = {
    krypton:  { id: 'krypton',  elKey: 'kr', label: 'Krypton',  colors: ['#34d399', '#c084fc', '#f0fdf4'] },
    hydrogen: { id: 'hydrogen', elKey: 'h',  label: 'Hydrogen', colors: ['#f43f5e', '#38bdf8', '#ffe4e6'] },
    helium:   { id: 'helium',   elKey: 'he', label: 'Helium',   colors: ['#fbbf24', '#fb923c', '#fef3c7'] },
    neon:     { id: 'neon',     elKey: 'ne', label: 'Neon',     colors: ['#ff5722', '#ff9800', '#fff3c4'] },
    titanium: { id: 'titanium', elKey: 'ti', label: 'Titanium', colors: ['#60a5fa', '#38bdf8', '#f8fafc'] },
    argon:    { id: 'argon',    elKey: 'ar', label: 'Argon',    colors: ['#a855f7', '#6366f1', '#f3e8ff'] },
    off:      { id: 'off',      elKey: '',   label: 'Off',      colors: null },
  };
  const BACKDROP_NODE_PRIO = Object.freeze({ running: 5, failed: 4, needs_input: 4, recovering: 4, blocked: 3, review: 3, waiting: 2, ok: 1 });
  const BACKDROP_MAX_SYNC_NODES = 128;

  const LA_EXTRA_ASCII = {
    ',': ['.....', '.....', '.....', '.....', '.....', '..#..', '.#...'],
    ';': ['.....', '.....', '..#..', '.....', '.....', '..#..', '.#...'],
    '`': ['.#...', '..#..', '.....', '.....', '.....', '.....', '.....'],
    '~': ['.....', '.....', '.#.#.', '#.#..', '.....', '.....', '.....'],
    '/': ['....#', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    '\\': ['#....', '.#...', '..#..', '..#..', '...#.', '....#', '.....'],
    '|': ['..#..', '..#..', '..#..', '..#..', '..#..', '..#..', '.....'],
    'x': ['.....', '.....', '#...#', '.#.#.', '..#..', '.#.#.', '#...#'],
    '%': ['.#..#', '...#.', '..#..', '..#..', '.#...', '#..#.', '.....'],
    '&': ['.##..', '#..#.', '.##..', '#.#..', '#..#.', '.##.#', '.....'],
    '$': ['..#..', '.####', '#.#..', '.###.', '..#.#', '####.', '..#..'],
    'W': ['#...#', '#...#', '#...#', '#.#.#', '##.##', '#...#', '.....'],
  };

  const LA_BRAILLE_GLYPHS = {
    b0:  ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    b1:  ['.....', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b2:  ['.#...', '.....', '.....', '.....', '.....', '.....', '.....'],
    b3:  ['.#...', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b4:  ['...#.', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b5:  ['.#...', '.....', '.....', '.....', '.#...', '.....', '.....'],
    b6:  ['.#.#.', '.....', '.#...', '.....', '.....', '.....', '.....'],
    b7:  ['.#...', '.....', '.#.#.', '.....', '.#...', '.....', '.....'],
    b8:  ['...#.', '.....', '.#.#.', '.....', '...#.', '.....', '.....'],
    b9:  ['.#.#.', '.....', '.#.#.', '.....', '.....', '.....', '.....'],
    b10: ['.#...', '.....', '...#.', '.....', '.#...', '.....', '...#.'],
    b11: ['.#.#.', '.....', '.#...', '.....', '.#.#.', '.....', '.....'],
    b12: ['.#...', '.....', '.#.#.', '.....', '.#.#.', '.....', '.....'],
    b13: ['.#.#.', '.....', '.#.#.', '.....', '.#...', '.....', '...#.'],
    b14: ['.#.#.', '.....', '.#.#.', '.....', '.#.#.', '.....', '.....'],
    b15: ['.#.#.', '.....', '.#.#.', '.....', '.#.#.', '.....', '.#.#.'],
  };

  const LA_HEX_GLYPHS = {
    h_dot: ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    '0': ['.##..', '#..#.', '#.##.', '##.#.', '#..#.', '.##..', '.....'],
    '1': ['..#..', '.##..', '..#..', '..#..', '..#..', '.###.', '.....'],
    '2': ['###..', '...#.', '..#..', '.#...', '#....', '####.', '.....'],
    '3': ['###..', '...#.', '.##..', '...#.', '...#.', '###..', '.....'],
    '4': ['#..#.', '#..#.', '####.', '...#.', '...#.', '...#.', '.....'],
    '5': ['####.', '#....', '###..', '...#.', '#..#.', '.##..', '.....'],
    '6': ['.##..', '#....', '###..', '#..#.', '#..#.', '.##..', '.....'],
    '7': ['####.', '...#.', '..#..', '..#..', '.#...', '.#...', '.....'],
    '8': ['.##..', '#..#.', '.##..', '#..#.', '#..#.', '.##..', '.....'],
    '9': ['.##..', '#..#.', '.###.', '...#.', '...#.', '##...', '.....'],
    A:   ['.##..', '#..#.', '#..#.', '####.', '#..#.', '#..#.', '.....'],
    B:   ['###..', '#..#.', '###..', '#..#.', '#..#.', '###..', '.....'],
    C:   ['.###.', '#....', '#....', '#....', '#....', '.###.', '.....'],
    D:   ['###..', '#..#.', '#..#.', '#..#.', '#..#.', '###..', '.....'],
    E:   ['####.', '#....', '###..', '#....', '#....', '####.', '.....'],
    F:   ['####.', '#....', '###..', '#....', '#....', '#....', '.....'],
  };

  const LA_KANA_GLYPHS = {
    sp:  ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot: ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    sub: ['.....', '.#...', '..#..', '.....', '.....', '.....', '.....'],
    no:  ['...#.', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    ri:  ['#..#.', '#..#.', '#..#.', '...#.', '..#..', '.#...', '.....'],
    i:   ['...#.', '..#..', '.##..', '#.#..', '..#..', '..#..', '.....'],
    to:  ['.#...', '.#...', '.###.', '.#...', '.#...', '.#...', '.....'],
    ni:  ['.....', '.###.', '.....', '.....', '####.', '.....', '.....'],
    ha:  ['.....', '.#.#.', '#...#', '#...#', '.....', '.....', '.....'],
    ko:  ['####.', '...#.', '...#.', '...#.', '...#.', '####.', '.....'],
    shi: ['#....', '.#...', '....#', '#..#.', '.##..', '.....', '.....'],
    tsu: ['#.#..', '#.#..', '...#.', '..#..', '..#..', '.#...', '.....'],
    ku:  ['.#...', '.###.', '#..#.', '...#.', '..#..', '.#...', '.....'],
    ta:  ['.#...', '.###.', '#..#.', '.##..', '..#..', '.#...', '.....'],
    na:  ['..#..', '####.', '..#..', '..#..', '.#...', '#....', '.....'],
    te:  ['.###.', '.....', '####.', '..#..', '.#...', '.#...', '.....'],
    ra:  ['.##..', '.....', '####.', '...#.', '..#..', '.#...', '.....'],
    wa:  ['####.', '#..#.', '#..#.', '...#.', '..#..', '.#...', '.....'],
    a:   ['####.', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    ka:  ['.#...', '####.', '.#.#.', '.#.#.', '#..#.', '..#..', '.....'],
    sa:  ['.#.#.', '####.', '.#.#.', '.#.#.', '...#.', '..#..', '.....'],
    mi:  ['.###.', '.....', '.###.', '.....', '..###', '.....', '.....'],
    ro:  ['####.', '#..#.', '#..#.', '#..#.', '#..#.', '####.', '.....'],
    mu:  ['..#..', '.#...', '#....', '####.', '...#.', '....#', '.....'],
    ma:  ['####.', '...#.', '..#..', '.#...', '..#..', '...#.', '.....'],
    mo:  ['.###.', '..#..', '####.', '..#..', '..#..', '..##.', '.....'],
    ki:  ['..#..', '####.', '..#..', '####.', '..#..', '...#.', '.....'],
    yo:  ['####.', '...#.', '####.', '...#.', '...#.', '####.', '.....'],
    e:   ['####.', '..#..', '..#..', '..#..', '..#..', '####.', '.....'],
    ne:  ['..#..', '####.', '..#..', '.##..', '#.#.#', '..#..', '.....'],
  };

  const LA_CIRCUIT_GLYPHS = {
    sp:     ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot:    ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    pad:    ['.....', '.....', '..#..', '.#.#.', '..#..', '.....', '.....'],
    hz:     ['.....', '.....', '.....', '#####', '.....', '.....', '.....'],
    vt:     ['..#..', '..#..', '..#..', '..#..', '..#..', '..#..', '..#..'],
    tl:     ['.....', '.....', '.....', '..###', '..#..', '..#..', '..#..'],
    tr:     ['.....', '.....', '.....', '###..', '..#..', '..#..', '..#..'],
    bl:     ['..#..', '..#..', '..#..', '..###', '.....', '.....', '.....'],
    br:     ['..#..', '..#..', '..#..', '###..', '.....', '.....', '.....'],
    teeR:   ['..#..', '..#..', '..#..', '..###', '..#..', '..#..', '..#..'],
    teeL:   ['..#..', '..#..', '..#..', '###..', '..#..', '..#..', '..#..'],
    teeD:   ['.....', '.....', '.....', '#####', '..#..', '..#..', '..#..'],
    teeU:   ['..#..', '..#..', '..#..', '#####', '.....', '.....', '.....'],
    plus:   ['..#..', '..#..', '..#..', '#####', '..#..', '..#..', '..#..'],
    dHz:    ['.....', '.....', '#####', '.....', '#####', '.....', '.....'],
    dVt:    ['.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.'],
    dCross: ['.#.#.', '.#.#.', '#####', '.#.#.', '#####', '.#.#.', '.#.#.'],
    viaH:   ['.....', '.....', '.###.', '#.#.#', '.###.', '.....', '.....'],
    viaV:   ['..#..', '.###.', '.#.#.', '.###.', '..#..', '..#..', '..#..'],
    dogF0:  ['.....', '...##', '..#..', '.#...', '##...', '.....', '.....'],
    dogF1:  ['....#', '...#.', '..#..', '.#...', '#....', '.....', '.....'],
    dogF2:  ['...##', '..##.', '.#.#.', '##...', '#....', '.....', '.....'],
    dogB0:  ['.....', '##...', '..#..', '...#.', '....#', '.....', '.....'],
    dogB1:  ['#....', '.#...', '..#..', '...#.', '....#', '.....', '.....'],
    dogB2:  ['##...', '.#.#.', '..##.', '...##', '....#', '.....', '.....'],
  };

  const LA_HALFTONE_GLYPHS = {
    h0: ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    h1: ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    h2: ['.....', '.....', '..#..', '.....', '..#..', '.....', '.....'],
    h3: ['.....', '.....', '..#..', '.###.', '..#..', '.....', '.....'],
    h4: ['.....', '.....', '.###.', '.###.', '.###.', '.....', '.....'],
    h5: ['.....', '..#..', '.###.', '.###.', '.###.', '..#..', '.....'],
    h6: ['.....', '.###.', '.###.', '#####', '.###.', '.###.', '.....'],
    h7: ['.....', '.###.', '#####', '#####', '#####', '.###.', '.....'],
    h8: ['..#..', '.###.', '#####', '#####', '#####', '.###.', '..#..'],
    h9: ['.###.', '#####', '#####', '#####', '#####', '#####', '.###.'],
    hA: ['.....', '.....', '.#...', '..#..', '.....', '.....', '.....'],
    hB: ['.....', '.....', '...#.', '..#..', '.....', '.....', '.....'],
  };

  const LA_BLOCK_GLYPHS = {
    b_sp:   ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    b_pt:   ['#....', '.....', '.....', '.....', '.....', '.....', '.....'],
    b_ul:   ['##...', '##...', '##...', '.....', '.....', '.....', '.....'],
    b_ur:   ['...##', '...##', '...##', '.....', '.....', '.....', '.....'],
    b_ll:   ['.....', '.....', '.....', '.....', '##...', '##...', '##...'],
    b_lr:   ['.....', '.....', '.....', '.....', '...##', '...##', '...##'],
    b_top:  ['#####', '#####', '#####', '.....', '.....', '.....', '.....'],
    b_bot:  ['.....', '.....', '.....', '.....', '#####', '#####', '#####'],
    b_left: ['##...', '##...', '##...', '##...', '##...', '##...', '##...'],
    b_rgt:  ['...##', '...##', '...##', '...##', '...##', '...##', '...##'],
    b_d1:   ['##...', '##...', '##...', '.....', '...##', '...##', '...##'],
    b_d2:   ['...##', '...##', '...##', '.....', '##...', '##...', '##...'],
    b_sh1:  ['#.#.#', '.....', '.#.#.', '.....', '#.#.#', '.....', '.#.#.'],
    b_sh2:  ['#.#.#', '.#.#.', '#.#.#', '.#.#.', '#.#.#', '.#.#.', '#.#.#'],
    b_q1:   ['#####', '#####', '#####', '.....', '##...', '##...', '##...'],
    b_q2:   ['#####', '#####', '#####', '.....', '...##', '...##', '...##'],
    b_q3:   ['##...', '##...', '##...', '.....', '#####', '#####', '#####'],
    b_q4:   ['...##', '...##', '...##', '.....', '#####', '#####', '#####'],
    b_sh3:  ['#####', '.#.#.', '#####', '#.#.#', '#####', '.#.#.', '#####'],
    b_frm:  ['#####', '#...#', '#.#.#', '#...#', '#.#.#', '#...#', '#####'],
    b_full: ['#####', '#####', '#####', '#####', '#####', '#####', '#####'],
  };

  const LA_RUNE_GLYPHS = {
    sp:    ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot:   ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    circ:  ['.....', '.....', '..#..', '.#.#.', '..#..', '.....', '.....'],
    plus:  ['.....', '..#..', '..#..', '#####', '..#..', '..#..', '.....'],
    mul:   ['.....', '#...#', '.#.#.', '..#..', '.#.#.', '#...#', '.....'],
    ring:  ['.....', '.###.', '#...#', '#...#', '#...#', '.###.', '.....'],
    diam:  ['..#..', '.#.#.', '#...#', '#...#', '.#.#.', '..#..', '.....'],
    star4h:['..#..', '..#..', '.#.#.', '##.##', '.#.#.', '..#..', '..#..'],
    star4s:['..#..', '.###.', '.###.', '#####', '.###.', '.###.', '..#..'],
    hex:   ['..#..', '.#.#.', '#...#', '#...#', '#...#', '.#.#.', '..#..'],
    hexC:  ['..#..', '.#.#.', '#...#', '#.#.#', '#...#', '.#.#.', '..#..'],
    star6: ['..#..', '#.#.#', '.###.', '.....', '.###.', '#.#.#', '..#..'],
    sun:   ['.....', '.###.', '#...#', '#.#.#', '#...#', '.###.', '.....'],
    star8: ['#.#.#', '.###.', '#####', '.###.', '#.#.#', '..#..', '.....'],
  };

  const LA_TOPO_GLYPHS = {
    sp:   ['.....', '.....', '.....', '.....', '.....', '.....', '.....'],
    dot:  ['.....', '.....', '.....', '..#..', '.....', '.....', '.....'],
    tild: ['.....', '.....', '.##..', '#..##', '.....', '.....', '.....'],
    hz1:  ['.....', '.....', '.....', '#####', '.....', '.....', '.....'],
    hz2:  ['.....', '##.##', '..#..', '.....', '.#.#.', '##.##', '.....'],
    eq2:  ['.....', '.....', '#####', '.....', '#####', '.....', '.....'],
    tri:  ['.....', '#####', '.....', '#####', '.....', '#####', '.....'],
    triH: ['#####', '.....', '#####', '.....', '#####', '.....', '#####'],
    vt1:  ['..#..', '..#..', '..#..', '..#..', '..#..', '..#..', '..#..'],
    vt2:  ['.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.', '.#.#.'],
    vt3:  ['#.#.#', '#.#.#', '#.#.#', '#.#.#', '#.#.#', '#.#.#', '#.#.#'],
    s1:   ['....#', '...#.', '..#..', '..#..', '.#...', '#....', '.....'],
    s2:   ['...##', '..#..', '.#..#', '#..#.', '..#..', '.#...', '#....'],
    s3:   ['##.##', '#..#.', '.##..', '#..#.', '..##.', '#..#.', '.##..'],
    bs1:  ['#....', '.#...', '..#..', '..#..', '...#.', '....#', '.....'],
    bs2:  ['##...', '..#..', '#..#.', '.#..#', '..#..', '...#.', '....#'],
    bs3:  ['##.##', '.#..#', '..##.', '.#..#', '.##..', '.#..#', '##.##'],
  };

  function laBuildGlyphRows(normTex) {
    const rev = (g) => g.slice().reverse();
    const asciiSrc = Object.assign({}, LA_FONT5X7, LA_EXTRA_ASCII);
    const fillFromPools = (rampArr, tierPools) => {
      const out = [];
      for (let i = 0; i < LA_RAMP.length; i++) out.push(rev(rampArr[i] || rampArr[rampArr.length - 1]));
      for (let w = 0; w < LA_WEIGHTS.length; w++) {
        const pool = tierPools[w];
        for (let b = 0; b < LA_BINS; b++) out.push(rev(pool[b % pool.length]));
      }
      return out;
    };
    if (normTex === 'ascii') {
      const a = (ch) => asciiSrc[ch] || asciiSrc['.'];
      return fillFromPools(
        [' ', '.', ':', '-', '=', '+', '*', '#', '%', '@'].map(a),
        [
          ['.', ',', ':', ';', '-', '~', '`', '.'].map(a),
          ['-', '/', '+', '=', '|', '\\', '~', 'o'].map(a),
          ['*', 'x', '=', '+', 'o', '&', '%', '#'].map(a),
          ['#', '@', '%', '&', '#', '$', '@', 'W'].map(a),
        ]
      );
    }
    if (normTex === 'braille') {
      const br = (k) => LA_BRAILLE_GLYPHS[k];
      return fillFromPools(
        ['b0', 'b1', 'b3', 'b4', 'b6', 'b7', 'b9', 'b11', 'b13', 'b15'].map(br),
        [
          ['b1', 'b2', 'b3', 'b4', 'b5', 'b1', 'b2', 'b4'].map(br),
          ['b6', 'b7', 'b8', 'b9', 'b10', 'b7', 'b8', 'b6'].map(br),
          ['b11', 'b12', 'b13', 'b10', 'b11', 'b12', 'b14', 'b13'].map(br),
          ['b14', 'b15', 'b13', 'b14', 'b15', 'b14', 'b15', 'b13'].map(br),
        ]
      );
    }
    if (normTex === 'hex') {
      const hx = (k) => LA_HEX_GLYPHS[k] || LA_HEX_GLYPHS['0'];
      return fillFromPools(
        ['h_dot', '1', '7', 'C', '3', 'A', '5', '6', '0', '8'].map(hx),
        [
          ['0', '1', '0', '1', '7', '1', '0', 'C'].map(hx),
          ['2', '3', '4', '5', '7', 'C', 'F', '1'].map(hx),
          ['6', '9', 'A', 'D', 'E', '3', '5', 'F'].map(hx),
          ['8', 'B', '0', 'D', 'E', 'A', '6', '9'].map(hx),
        ]
      );
    }
    if (normTex === 'katakana') {
      const ka = (k) => LA_KANA_GLYPHS[k] || LA_KANA_GLYPHS.dot;
      return fillFromPools(
        ['sp', 'dot', 'sub', 'no', 'ni', 'to', 'ha', 'ku', 'ka', 'ro'].map(ka),
        [
          ['no', 'ri', 'to', 'ni', 'ha', 'ko', 'shi', 'i'].map(ka),
          ['tsu', 'ku', 'ta', 'na', 'ra', 'wa', 'te', 'a'].map(ka),
          ['ka', 'sa', 'e', 'mi', 'ro', 'mu', 'ma', 'mo'].map(ka),
          ['ki', 'yo', 'ne', 'ka', 'sa', 'ro', 'mo', 'ne'].map(ka),
        ]
      );
    }
    if (normTex === 'halftone') {
      const ht = (k) => LA_HALFTONE_GLYPHS[k];
      return fillFromPools(
        ['h0', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'h7', 'h8', 'h9'].map(ht),
        [
          ['h1', 'hA', 'h2', 'hB', 'h1', 'h2', 'hA', 'hB'].map(ht),
          ['h3', 'h4', 'h3', 'h4', 'h3', 'h4', 'h3', 'h2'].map(ht),
          ['h5', 'h6', 'h5', 'h6', 'h5', 'h6', 'h5', 'h6'].map(ht),
          ['h7', 'h8', 'h9', 'h8', 'h7', 'h9', 'h8', 'h9'].map(ht),
        ]
      );
    }
    if (normTex === 'blocks') {
      const bl = (k) => LA_BLOCK_GLYPHS[k];
      return fillFromPools(
        ['b_sp', 'b_pt', 'b_ul', 'b_sh1', 'b_bot', 'b_sh2', 'b_d1', 'b_q2', 'b_sh3', 'b_frm'].map(bl),
        [
          ['b_ul', 'b_ur', 'b_ll', 'b_lr', 'b_sh1', 'b_ul', 'b_lr', 'b_pt'].map(bl),
          ['b_top', 'b_bot', 'b_left', 'b_rgt', 'b_d1', 'b_d2', 'b_sh1', 'b_top'].map(bl),
          ['b_q1', 'b_q2', 'b_q3', 'b_q4', 'b_sh2', 'b_d1', 'b_d2', 'b_sh2'].map(bl),
          ['b_sh3', 'b_frm', 'b_full', 'b_sh3', 'b_frm', 'b_sh2', 'b_sh3', 'b_full'].map(bl),
        ]
      );
    }
    if (normTex === 'runes') {
      const rn = (k) => LA_RUNE_GLYPHS[k];
      return fillFromPools(
        ['sp', 'dot', 'circ', 'plus', 'mul', 'ring', 'diam', 'star4h', 'star4s', 'hex'].map(rn),
        [
          ['dot', 'circ', 'dot', 'circ', 'dot', 'plus', 'circ', 'dot'].map(rn),
          ['plus', 'mul', 'diam', 'ring', 'plus', 'mul', 'diam', 'circ'].map(rn),
          ['ring', 'diam', 'star4h', 'hex', 'sun', 'star6', 'star4h', 'mul'].map(rn),
          ['star4s', 'hexC', 'star8', 'sun', 'hex', 'star4s', 'star6', 'hexC'].map(rn),
        ]
      );
    }
    if (normTex === 'circuit') {
      const cc = (k) => LA_CIRCUIT_GLYPHS[k];
      const binTiers = [
        ['hz', 'dogF0', 'dogF1', 'viaV', 'vt', 'viaV', 'dogB1', 'dogB0'],
        ['viaH', 'bl', 'dogF1', 'tl', 'viaV', 'tr', 'dogB1', 'br'],
        ['teeD', 'teeR', 'dogF2', 'teeU', 'plus', 'teeL', 'dogB2', 'teeD'],
        ['dHz', 'dCross', 'dogF2', 'dVt', 'dCross', 'dVt', 'dogB2', 'dHz'],
      ];
      return fillFromPools(
        ['sp', 'dot', 'pad', 'hz', 'bl', 'teeR', 'teeU', 'plus', 'dHz', 'dCross'].map(cc),
        binTiers.map((row) => row.map(cc))
      );
    }
    if (normTex === 'topo') {
      const tp = (k) => LA_TOPO_GLYPHS[k];
      const binTiers = [
        ['tild', 's1', 's1', 's1', 'vt1', 'bs1', 'bs1', 'bs1'],
        ['hz2', 's1', 's2', 's1', 'vt2', 'bs1', 'bs2', 'bs1'],
        ['eq2', 's2', 's2', 's3', 'vt2', 'bs2', 'bs2', 'bs3'],
        ['triH', 's3', 's3', 's2', 'vt3', 'bs3', 'bs3', 'bs2'],
      ];
      return fillFromPools(
        ['sp', 'dot', 'tild', 's1', 'bs1', 'eq2', 's2', 'tri', 'triH', 's3'].map(tp),
        binTiers.map((row) => row.map(tp))
      );
    }
    // Fallback: strokes (never reached for known canonical IDs)
    return null;
  }

  function laPackRowSpans(glyphBottomUp) {
    const spans = [];
    for (let y = 0; y < LA_CELL_H; y++) {
      const topY = LA_CELL_H - 1 - y;
      const row = glyphBottomUp[y];
      let x = 0;
      while (x < LA_CELL_W) {
        if (row.charCodeAt(x) === 35) {
          const sx = x;
          while (x < LA_CELL_W && row.charCodeAt(x) === 35) x++;
          spans.push([sx, topY, x - sx]);
        } else {
          x++;
        }
      }
    }
    return spans;
  }

  function resolveElementSpectrum(themeId) {
    const entry = LA_THEMES[normalizeGraphBgTheme(themeId)] || LA_THEMES.titanium;
    if (!entry.colors) return null;
    const live = entry.elKey && N.fmt?.ELEMENT_PLASMA?.[entry.elKey]?.colors;
    const cols = Array.isArray(live) && live.length >= 3 ? live : entry.colors;
    const fallback = [
      parseCssRgb(cols[0], [0.204, 0.827, 0.6]),
      parseCssRgb(cols[1], [0.753, 0.518, 0.988]),
      parseCssRgb(cols[2], [0.941, 0.992, 0.957]),
    ];
    // Sample authored theme tokens only when the spectrum is resolved, never per frame.
    if (!root.document?.documentElement || typeof root.getComputedStyle !== 'function') return fallback;
    try {
      const css = root.getComputedStyle(root.document.documentElement);
      if (typeof css?.getPropertyValue !== 'function') return fallback;
      return ['primary', 'secondary', 'core'].map((part, i) =>
        parseCssRgb(css.getPropertyValue(`--graph-${entry.elKey}-${part}`), fallback[i]));
    } catch (_) { return fallback; }
  }

  function laStrokeGlyph(theta, halfLen, halfThick) {
    const rows = [];
    const dx = Math.cos(theta);
    const dy = Math.sin(theta);
    const cx = 1.5;
    const cy = 3.5;
    for (let y = 0; y < LA_CELL_H; y++) {
      let row = '';
      for (let x = 0; x < LA_CELL_W; x++) {
        if (x === LA_CELL_W - 1 || y === 0) {
          row += '.';
          continue;
        }
        let hit = 0;
        for (let sy = 0; sy < 4; sy++) {
          const py = y + (sy + 0.5) * 0.25 - cy;
          for (let sx = 0; sx < 4; sx++) {
            const px = x + (sx + 0.5) * 0.25 - cx;
            const along = px * dx + py * dy;
            const across = Math.abs(-px * dy + py * dx);
            if (across <= halfThick && Math.abs(along) <= halfLen) hit++;
          }
        }
        row += hit >= 5 ? '#' : '.';
      }
      rows.push(row);
    }
    return rows;
  }

  function laLitCount(rows) {
    let n = 0;
    for (let y = 0; y < rows.length; y++) {
      const r = rows[y];
      for (let x = 0; x < r.length; x++) if (r.charCodeAt(x) === 35) n++;
    }
    return n;
  }

  function laFitStroke(theta, halfLen, target) {
    let best = null;
    let bestCost = Infinity;
    for (let hl = 1.0; hl <= 4.3; hl += 0.25) {
      const maxHt = hl * 0.52;
      for (let ht = 0.2; ht <= maxHt; ht += 0.08) {
        const g = laStrokeGlyph(theta, hl, ht);
        const cost = Math.abs(laLitCount(g) - target) * 10 + Math.abs(hl - halfLen) + ht * 0.12;
        if (cost < bestCost) {
          best = g;
          bestCost = cost;
          if (cost < 0.25) return best;
        }
      }
    }
    return best || laStrokeGlyph(theta, halfLen, 0.55);
  }

  const LA_ATLAS_MAX = 4;
  function getLivingAsciiAtlas(texture = 'ascii') {
    const normTex = normalizeGraphBgTexture(texture);
    if (cachedLivingAtlases.has(normTex)) {
      const hit = cachedLivingAtlases.get(normTex);
      cachedLivingAtlases.delete(normTex);
      cachedLivingAtlases.set(normTex, hit);
      return hit;
    }
    let glyphs = normTex === 'strokes' ? null : laBuildGlyphRows(normTex);
    if (!glyphs) {
      glyphs = [];
      for (let i = 0; i < LA_RAMP.length; i++) {
        glyphs.push(LA_FONT5X7[LA_RAMP[i]].slice().reverse());
      }
      for (let w = 0; w < LA_WEIGHTS.length; w++) {
        for (let b = 0; b < LA_BINS; b++) {
          glyphs.push(laFitStroke((b / LA_BINS) * Math.PI, LA_WEIGHTS[w][0], LA_WEIGHTS[w][1]));
        }
      }
    }
    const count = glyphs.length;
    const width = LA_CELL_W * count;
    const data = new Uint8Array(width * LA_CELL_H * 4);
    const covers = new Float32Array(count);
    const spans = new Array(count);
    for (let gi = 0; gi < count; gi++) {
      const g = glyphs[gi];
      const cov = Math.max(0.02, laLitCount(g) / (LA_CELL_W * LA_CELL_H));
      covers[gi] = cov;
      spans[gi] = laPackRowSpans(g);
      const covByte = Math.max(1, Math.min(255, Math.round(cov * 255)));
      for (let y = 0; y < LA_CELL_H; y++) {
        const row = g[y];
        for (let x = 0; x < LA_CELL_W; x++) {
          const o = (y * width + gi * LA_CELL_W + x) * 4;
          const lit = row.charCodeAt(x) === 35 ? 255 : 0;
          data[o] = lit;
          data[o + 1] = covByte;
          data[o + 2] = 0;
          data[o + 3] = 255;
        }
      }
    }
    const atlas = { texture: normTex, data, width, height: LA_CELL_H, count, strokes: LA_RAMP.length, glyphs, covers, spans };
    if (cachedLivingAtlases.size >= LA_ATLAS_MAX) {
      cachedLivingAtlases.delete(cachedLivingAtlases.keys().next().value);
    }
    cachedLivingAtlases.set(normTex, atlas);
    return atlas;
  }

  function getGraphBgTexture() {
    if (N.livingGrid && typeof N.livingGrid.getTexture === 'function') {
      return N.livingGrid.getTexture();
    }
    const storeTex = N.store?.getState?.()?.prefs?.graphBgTexture;
    if (storeTex) return normalizeGraphBgTexture(storeTex);
    return G.currentGraphBgTexture;
  }

  const TEX_BTN_SEL = '[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]';
  function syncTextureButtons(activeTexture) {
    if (typeof document === 'undefined' || typeof document.querySelectorAll !== 'function') return;
    document.querySelectorAll(TEX_BTN_SEL).forEach((btn) => {
      const raw = btn.getAttribute('data-pref-graph-tex')
        || btn.getAttribute('data-pref-graph-texture')
        || btn.getAttribute('data-pref-graph-bg-texture');
      const isOn = normalizeGraphBgTexture(raw) === activeTexture;
      btn.classList.toggle('active', isOn);
      btn.setAttribute('aria-pressed', String(isOn));
    });
  }

  function setGraphBgTexture(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    G.currentGraphBgTexture = next;
    try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
    if (N.livingGrid && typeof N.livingGrid.setTexture === 'function') {
      return N.livingGrid.setTexture(next, opts);
    }
    syncTextureButtons(next);
    if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: next }, { fromServer: false }));
    }
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
    }
    return next;
  }

  function parseCssRgb(str, fallback) {
    if (!str || typeof str !== 'string') return fallback;
    const s = str.trim();
    if (s.startsWith('#')) {
      const hex = s.slice(1);
      if (hex.length === 3) {
        return [parseInt(hex[0] + hex[0], 16) / 255, parseInt(hex[1] + hex[1], 16) / 255, parseInt(hex[2] + hex[2], 16) / 255];
      }
      if (hex.length >= 6) {
        return [parseInt(hex.slice(0, 2), 16) / 255, parseInt(hex.slice(2, 4), 16) / 255, parseInt(hex.slice(4, 6), 16) / 255];
      }
    }
    const m = s.match(/rgba?\(\s*([0-9.]+)[,\s]+([0-9.]+)[,\s]+([0-9.]+)/i);
    if (m) return [Number(m[1]) / 255, Number(m[2]) / 255, Number(m[3]) / 255];
    return fallback;
  }

  function resolveThemeRgb(el, varName, fallback) {
    try {
      if (typeof root.getComputedStyle !== 'function' || !el) return fallback;
      const cs = root.getComputedStyle(el);
      const raw = typeof cs?.getPropertyValue === 'function' ? cs.getPropertyValue(varName) : '';
      const direct = raw ? parseCssRgb(raw, null) : null;
      if (direct) return direct;
      if (typeof document === 'undefined' || typeof document.createElement !== 'function' || typeof el.appendChild !== 'function') return fallback;
      const probe = el._laProbe || (() => {
        const d = document.createElement('span');
        d.style.cssText = 'position:absolute;width:0;height:0;visibility:hidden;pointer-events:none;';
        el.appendChild(d);
        el._laProbe = d;
        return d;
      })();
      probe.style.color = `var(${varName})`;
      return parseCssRgb(root.getComputedStyle(probe)?.color, fallback);
    } catch (_) {
      return fallback;
    }
  }


  function compileGlShader(gl, type, src) {
    const sh = gl.createShader(type);
    if (!sh) return null;
    gl.shaderSource(sh, src);
    gl.compileShader(sh);
    if (!gl.getShaderParameter(sh, gl.COMPILE_STATUS)) { gl.deleteShader(sh); return null; }
    return sh;
  }

  function createGlProgram(gl, vsSrc, fsSrc) {
    const vs = compileGlShader(gl, gl.VERTEX_SHADER, vsSrc);
    const fs = compileGlShader(gl, gl.FRAGMENT_SHADER, fsSrc);
    if (!vs || !fs) { if (vs) gl.deleteShader(vs); if (fs) gl.deleteShader(fs); return null; }
    const prog = gl.createProgram();
    gl.attachShader(prog, vs);
    gl.attachShader(prog, fs);
    gl.linkProgram(prog);
    gl.deleteShader(vs);
    gl.deleteShader(fs);
    if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) { gl.deleteProgram(prog); return null; }
    return prog;
  }

  const STROKE_BIN_SHRINK_LEN = 1024;
  const IS_LITTLE_ENDIAN = (() => {
    try {
      return new Uint8Array(new Uint32Array([0x01020304]).buffer)[0] === 4;
    } catch (_) { return true; }
  })();
  const packRgba32 = IS_LITTLE_ENDIAN
    ? (r, g, b, a) => (((a & 255) << 24) | ((b & 255) << 16) | ((g & 255) << 8) | (r & 255)) >>> 0
    : (r, g, b, a) => (((r & 255) << 24) | ((g & 255) << 16) | ((b & 255) << 8) | (a & 255)) >>> 0;

  function resetStrokeBins(strokeBins) {
    if (!Array.isArray(strokeBins)) return;
    for (let bi = 0; bi < strokeBins.length; bi++) {
      if (!strokeBins[bi] || strokeBins[bi].length) strokeBins[bi] = [];
    }
  }

  function ensureBackdropPalette(lut2d, baseBg, curPri, curSec, curBright, _light) {
    const brR = Math.max(0, Math.min(255, Math.round(baseBg[0] * 255)));
    const brG = Math.max(0, Math.min(255, Math.round(baseBg[1] * 255)));
    const brB = Math.max(0, Math.min(255, Math.round(baseBg[2] * 255)));
    const p0 = Math.round(curPri[0] * 255), p1 = Math.round(curPri[1] * 255), p2 = Math.round(curPri[2] * 255);
    const s0 = Math.round(curSec[0] * 255), s1 = Math.round(curSec[1] * 255), s2 = Math.round(curSec[2] * 255);
    const bQ = Math.round(curBright * 100);
    const palKey = `${brR},${brG},${brB}|${p0},${p1},${p2}|${s0},${s1},${s2}|${bQ}|0`;
    if (lut2d._palKey === palKey && typeof lut2d[0] === 'string' && lut2d._lut32) {
      return lut2d;
    }
    lut2d._palKey = palKey;
    lut2d._baseCss = `rgb(${brR},${brG},${brB})`;
    lut2d._bgU32 = packRgba32(brR, brG, brB, 255);
    if (!lut2d._lut32) lut2d._lut32 = new Uint32Array(16);
    const brGain = curBright > 1 ? (1 + (curBright - 1) * 0.38) : 1;
    for (let bi = 0; bi < 16; bi++) {
      const fv = (bi + 0.5) / 16;
      const mixS = Math.min(1, fv * 0.55);
      const cr = Math.min(255, Math.round(((curPri[0] * (1 - mixS) + curSec[0] * mixS) * brGain) * 255));
      const cg = Math.min(255, Math.round(((curPri[1] * (1 - mixS) + curSec[1] * mixS) * brGain) * 255));
      const cb = Math.min(255, Math.round(((curPri[2] * (1 - mixS) + curSec[2] * mixS) * brGain) * 255));
      const alphaNum = Math.max(0.03, Math.min(1, (0.18 + 0.46 * fv) * curBright));
      lut2d[bi] = `rgba(${cr},${cg},${cb},${alphaNum.toFixed(2)})`;
      const invA = 1 - alphaNum;
      const outR = Math.min(255, Math.round(brR * invA + cr * alphaNum));
      const outG = Math.min(255, Math.round(brG * invA + cg * alphaNum));
      const outB = Math.min(255, Math.round(brB * invA + cb * alphaNum));
      lut2d._lut32[bi] = packRgba32(outR, outG, outB, 255);
    }
    return lut2d;
  }

  function drawBackdropCanvas2D(ctx2d, st) {
    const {
      baseBg, cssW, cssH, dpr, zoom, light, curBright,
      curPri, curSec, lut2d, strokeBins, texture, activeAtlas,
    } = st;
    if (!cssW || !cssH || cssW <= 0 || cssH <= 0) {
      resetStrokeBins(strokeBins);
      return 0;
    }
    ensureBackdropPalette(lut2d, baseBg, curPri, curSec, curBright, light);
    const isStrokes = texture === 'strokes' || !activeAtlas?.spans;
    const pw = (ctx2d.canvas && ctx2d.canvas.width > 0) ? ctx2d.canvas.width : (st.backingW || Math.max(1, Math.round(cssW * dpr)));
    const ph = (ctx2d.canvas && ctx2d.canvas.height > 0) ? ctx2d.canvas.height : (st.backingH || Math.max(1, Math.round(cssH * dpr)));
    const useImageData = !isStrokes
      && typeof ctx2d.createImageData === 'function'
      && typeof ctx2d.putImageData === 'function'
      && pw > 0 && ph > 0;
    let imgBuf = null;
    let u32 = null;
    let scaleX = 1;
    let scaleY = 1;
    if (useImageData) {
      imgBuf = st.imgCache;
      if (!imgBuf || imgBuf.w !== pw || imgBuf.h !== ph) {
        const img = ctx2d.createImageData(pw, ph);
        u32 = new Uint32Array(img.data.buffer);
        imgBuf = { w: pw, h: ph, img, u32 };
        st.imgCache = imgBuf;
      } else {
        u32 = imgBuf.u32;
      }
      u32.fill(lut2d._bgU32);
      scaleX = pw / cssW;
      scaleY = ph / cssH;
    } else {
      ctx2d.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx2d.fillStyle = lut2d._baseCss;
      ctx2d.fillRect(0, 0, cssW, cssH);
    }
    const z = Math.max(0.65, Math.min(2.0, Number(zoom) || 1));
    if (isStrokes) {
      ctx2d.lineCap = 'round';
      for (let bi = 0; bi < 16; bi++) strokeBins[bi].length = 0;
    } else if (!useImageData && Array.isArray(strokeBins)) {
      for (let bi = 0; bi < 16; bi++) strokeBins[bi].length = 0;
    } else {
      resetStrokeBins(strokeBins);
    }
    const lut32 = lut2d._lut32;
    const dot = Math.max(1, 1.15 * z);
    const dotPxX = useImageData ? Math.max(1, Math.round(dot * scaleX)) : 1;
    const dotPxY = useImageData ? Math.max(1, Math.round(dot * scaleY)) : 1;
    st.isStrokes = Number(isStrokes);
    const cellsDrawn = G.motion.field(st, {
      line(x1, y1, x2, y2, bi) {
        strokeBins[bi].push(x1, y1, x2, y2);
      },
      stamp(idx, bx, by, dot, bi) {
        const glyphSpans = activeAtlas.spans[idx];
        if (!glyphSpans?.length) return;
        if (useImageData) {
          const col32 = lut32[bi];
          const pxBase = Math.round(bx * scaleX);
          const pyBase = Math.round(by * scaleY);
          for (let si = 0; si < glyphSpans.length; si++) {
            const sp = glyphSpans[si];
            const x0 = Math.max(0, pxBase + sp[0] * dotPxX);
            const x1 = Math.min(pw, pxBase + (sp[0] + sp[2]) * dotPxX);
            if (x1 <= x0) continue;
            const y0 = Math.max(0, pyBase + sp[1] * dotPxY);
            const y1 = Math.min(ph, pyBase + (sp[1] + 1) * dotPxY);
            for (let py = y0; py < y1; py++) u32.fill(col32, py * pw + x0, py * pw + x1);
          }
        } else if (Array.isArray(strokeBins)) {
          const binArr = strokeBins[bi];
          for (let si = 0; si < glyphSpans.length; si++) {
            const sp = glyphSpans[si];
            binArr.push(bx + sp[0] * dot, by + sp[1] * dot, sp[2] * dot, dot);
          }
        } else {
          ctx2d.fillStyle = lut2d[bi];
          for (let si = 0; si < glyphSpans.length; si++) {
            const sp = glyphSpans[si];
            ctx2d.fillRect(bx + sp[0] * dot, by + sp[1] * dot, sp[2] * dot, dot);
          }
        }
      },
    });
    if (isStrokes) {
      for (let bi = 0; bi < 16; bi++) {
        const segs = strokeBins[bi];
        if (!segs.length) continue;
        ctx2d.strokeStyle = lut2d[bi];
        ctx2d.lineWidth = Math.max(1, (0.9 + ((bi + 0.5) / 16) * 1.1) * z);
        ctx2d.beginPath();
        for (let i = 0; i < segs.length; i += 4) { ctx2d.moveTo(segs[i], segs[i + 1]); ctx2d.lineTo(segs[i + 2], segs[i + 3]); }
        ctx2d.stroke();
        if (segs.length > STROKE_BIN_SHRINK_LEN) strokeBins[bi] = [];
        else segs.length = 0;
      }
    } else if (useImageData) {
      ctx2d.putImageData(imgBuf.img, 0, 0);
    } else if (Array.isArray(strokeBins)) {
      for (let bi = 0; bi < 16; bi++) {
        const rects = strokeBins[bi];
        if (!rects.length) continue;
        ctx2d.fillStyle = lut2d[bi];
        for (let i = 0; i < rects.length; i += 4) {
          ctx2d.fillRect(rects[i], rects[i + 1], rects[i + 2], rects[i + 3]);
        }
        if (rects.length > STROKE_BIN_SHRINK_LEN) strokeBins[bi] = [];
        else rects.length = 0;
      }
    }
    return cellsDrawn;
  }

  const GYRO_GRAD_REF = 64;
  function buildNovaBodyGrad(ctx, coreHex, c2, c1) {
    const body = ctx.createRadialGradient(0, 0, 0, 0, 0, GYRO_GRAD_REF);
    body.addColorStop(0, coreHex);
    body.addColorStop(0.48, rgbA(c2, 0.98));
    body.addColorStop(1, rgbA(c1, 0.92));
    return body;
  }
  function buildBoltBodyGrad(ctx, coreHex, c2, c1) {
    const grad = ctx.createLinearGradient(0, -GYRO_GRAD_REF * 0.5, 0, GYRO_GRAD_REF * 0.5);
    grad.addColorStop(0, coreHex);
    grad.addColorStop(0.5, rgbA(c2, 0.98));
    grad.addColorStop(1, rgbA(c1, 0.94));
    return grad;
  }
  function buildNucleusBodyGrad(ctx, coreHex, c1) {
    const body = ctx.createRadialGradient(-GYRO_GRAD_REF * 0.28, -GYRO_GRAD_REF * 0.28, GYRO_GRAD_REF * 0.1, 0, 0, GYRO_GRAD_REF);
    body.addColorStop(0, coreHex);
    body.addColorStop(0.55, rgbA(c1, 1));
    body.addColorStop(1, rgbA(c1, 0.85));
    return body;
  }

  function fillRadialHalo(ctx, cx, cy, r, stops, cacheKey) {
    if (cacheKey && typeof G.fillScaledGyroRadial === 'function' && typeof ctx.transform === 'function') {
      const sc = r / GYRO_GRAD_REF;
      ctx.save();
      ctx.transform(sc, 0, 0, sc, cx, cy);
      ctx.fillStyle = G.getGyroCtxGrad(ctx, cacheKey, () => {
        const g = ctx.createRadialGradient(0, 0, 0, 0, 0, GYRO_GRAD_REF);
        for (let i = 0; i < stops.length; i++) g.addColorStop(stops[i][0], stops[i][1]);
        return g;
      });
      ctx.beginPath();
      ctx.arc(0, 0, GYRO_GRAD_REF, 0, Math.PI * 2);
      ctx.fill();
      ctx.restore();
      return;
    }
    const g = (cacheKey && typeof G.getGyroCtxGrad === 'function')
      ? G.getGyroCtxGrad(ctx, `${cacheKey}|${Math.round(r)}`, () => {
          const gr = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
          for (let i = 0; i < stops.length; i++) gr.addColorStop(stops[i][0], stops[i][1]);
          return gr;
        })
      : (() => {
          const gr = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
          for (let i = 0; i < stops.length; i++) gr.addColorStop(stops[i][0], stops[i][1]);
          return gr;
        })();
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(cx, cy, r, 0, Math.PI * 2);
    ctx.fill();
  }

  function drawGyroCore(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t) {
    ctx.save();
    const cKey = `${spec.key}|${c1[0]},${c1[1]},${c1[2]}|${c2[0]},${c2[1]},${c2[2]}`;
    const canScale = typeof ctx.transform === 'function';
    if (spec.coreType === 'nova') {
      const r = s * (0.21 + 0.012 * Math.sin(t * 2.4));
      fillRadialHalo(ctx, cx, cy, r * 2.15, [[0, rgbA(core, 0.94)], [0.35, rgbA(c2, 0.56)], [0.7, rgbA(c1, 0.22)], [1, rgbA(c1, 0)]], `nh|${cKey}`);
      const d = r * 0.27 * Math.SQRT1_2;
      ctx.beginPath();
      ctx.moveTo(cx, cy - r); ctx.lineTo(cx + d, cy - d); ctx.lineTo(cx + r, cy); ctx.lineTo(cx + d, cy + d);
      ctx.lineTo(cx, cy + r); ctx.lineTo(cx - d, cy + d); ctx.lineTo(cx - r, cy); ctx.lineTo(cx - d, cy - d);
      ctx.closePath();
      if (canScale && typeof G.getGyroCtxGrad === 'function' && r > 0) {
        const sc = r / GYRO_GRAD_REF;
        ctx.save();
        ctx.transform(sc, 0, 0, sc, cx, cy);
        ctx.fillStyle = G.getGyroCtxGrad(ctx, `nb|${cKey}`, buildNovaBodyGrad, coreHex, c2, c1);
        ctx.fill();
        ctx.restore();
      } else {
        const body = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
        body.addColorStop(0, coreHex); body.addColorStop(0.48, rgbA(c2, 0.98)); body.addColorStop(1, rgbA(c1, 0.92));
        ctx.fillStyle = body;
        ctx.fill();
      }
    } else if (spec.coreType === 'bolt') {
      const isLite = spec.key === 'flash-lite';
      if (N._graphCathedral?.drawBolt?.(ctx, cx, cy, s, c1, c2, core, coreHex, isLite)) {
        ctx.restore();
        return;
      }
      const sc = isLite ? 0.70 : 1.02;
      const ga = isLite ? 0.68 : 1;
      fillRadialHalo(ctx, cx, cy, s * 0.34 * sc, [[0, rgbA(core, 0.88 * ga)], [0.42, rgbA(c2, 0.50 * ga)], [0.75, rgbA(c1, 0.18 * ga)], [1, rgbA(c1, 0)]], `bh|${cKey}|${isLite ? 'l' : 'f'}`);
      const [w, h] = [s * (isLite ? 0.27 : 0.36) * sc, s * 0.56 * sc];
      const [x0, y0] = [cx - w * 0.5, cy - h * 0.5];
      ctx.beginPath();
      if (isLite) {
        ctx.moveTo(x0 + 0.62 * w, y0); ctx.lineTo(x0 + 0.04 * w, y0 + 0.52 * h); ctx.lineTo(x0 + 0.44 * w, y0 + 0.52 * h);
        ctx.lineTo(x0 + 0.28 * w, y0 + h); ctx.lineTo(x0 + 0.96 * w, y0 + 0.44 * h); ctx.lineTo(x0 + 0.54 * w, y0 + 0.44 * h);
      } else {
        ctx.moveTo(x0 + 0.58 * w, y0); ctx.lineTo(x0, y0 + 0.56 * h); ctx.lineTo(x0 + 0.45 * w, y0 + 0.56 * h);
        ctx.lineTo(x0 + 0.36 * w, y0 + h); ctx.lineTo(x0 + w, y0 + 0.42 * h); ctx.lineTo(x0 + 0.54 * w, y0 + 0.42 * h);
      }
      ctx.closePath();
      if (canScale && typeof G.getGyroCtxGrad === 'function' && h > 0) {
        const bSc = h / GYRO_GRAD_REF;
        ctx.save();
        ctx.transform(bSc, 0, 0, bSc, cx, cy);
        ctx.fillStyle = G.getGyroCtxGrad(ctx, `bb|${cKey}`, buildBoltBodyGrad, coreHex, c2, c1);
        ctx.fill();
        ctx.restore();
      } else {
        const grad = ctx.createLinearGradient(cx, y0, cx, y0 + h);
        grad.addColorStop(0, coreHex); grad.addColorStop(0.5, rgbA(c2, 0.98)); grad.addColorStop(1, rgbA(c1, 0.94));
        ctx.fillStyle = grad;
        ctx.fill();
      }
      ctx.lineWidth = Math.max(0.5, s * 0.018); ctx.strokeStyle = rgbA(core, 0.84); ctx.stroke();
    } else if (spec.coreType === 'starburst') {
      const r = s * 0.2;
      fillRadialHalo(ctx, cx, cy, r * 2.0, [[0, rgbA(core, 0.88)], [0.38, rgbA(c2, 0.5)], [0.74, rgbA(c1, 0.2)], [1, rgbA(c1, 0)]], `sh|${cKey}`);
      const rot = t * 0.32;
      ctx.lineCap = 'round';
      for (let i = 0; i < 3; i++) {
        const a = rot + (i * Math.PI) / 3;
        const dx = Math.cos(a) * r;
        const dy = Math.sin(a) * r;
        ctx.beginPath(); ctx.moveTo(cx - dx, cy - dy); ctx.lineTo(cx + dx, cy + dy);
        ctx.lineWidth = Math.max(1.5, s * 0.072); ctx.strokeStyle = rgbA(c1, 0.88); ctx.stroke();
        ctx.lineWidth = Math.max(0.85, s * 0.036); ctx.strokeStyle = coreHex; ctx.stroke();
      }
      ctx.fillStyle = coreHex; ctx.beginPath(); ctx.arc(cx, cy, Math.max(1.3, s * 0.056), 0, Math.PI * 2); ctx.fill();
    } else {
      const r = Math.max(2.2, s * (spec.z >= 36 ? 0.072 : 0.07));
      fillRadialHalo(ctx, cx, cy, r * 3.3, [[0, rgbA(core, 0.94)], [0.36, rgbA(c1, 0.56)], [1, rgbA(c1, 0)]], `uh|${cKey}`);
      if (canScale && typeof G.getGyroCtxGrad === 'function' && r > 0) {
        const sc = r / GYRO_GRAD_REF;
        ctx.save();
        ctx.transform(sc, 0, 0, sc, cx, cy);
        ctx.fillStyle = G.getGyroCtxGrad(ctx, `ub|${cKey}`, buildNucleusBodyGrad, coreHex, c1);
        ctx.beginPath(); ctx.arc(0, 0, GYRO_GRAD_REF, 0, Math.PI * 2); ctx.fill();
        ctx.restore();
      } else {
        const body = ctx.createRadialGradient(cx - r * 0.28, cy - r * 0.28, r * 0.1, cx, cy, r);
        body.addColorStop(0, coreHex); body.addColorStop(0.55, rgbA(c1, 1)); body.addColorStop(1, rgbA(c1, 0.85));
        ctx.fillStyle = body; ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fill();
      }
    }
    ctx.restore();
  }

  function syncBackdropSettingsButtons(activeTheme) {
    if (typeof document === 'undefined' || typeof document.querySelectorAll !== 'function') return;
    document.querySelectorAll('[data-pref-graph-bg]').forEach((btn) => {
      const isOn = normalizeGraphBgTheme(btn.getAttribute('data-pref-graph-bg')) === activeTheme;
      btn.classList.toggle('active', isOn);
      btn.setAttribute('aria-pressed', String(isOn));
    });
  }

  function bindBackdropPrefControls(boundList, onTheme, onTexture) {
    if (typeof document === 'undefined' || typeof document.querySelectorAll !== 'function') return;
    const bindBtn = (btn, key, fn) => {
      if (btn.dataset[key] === '1') return;
      btn.dataset[key] = '1';
      btn.addEventListener('click', fn);
      boundList.push({ el: btn, handler: fn, key });
    };
    document.querySelectorAll('[data-pref-graph-bg]').forEach((btn) => {
      bindBtn(btn, 'prefGraphBgBound', (e) => {
        e.stopPropagation();
        onTheme(btn.getAttribute('data-pref-graph-bg'));
      });
    });
    document.querySelectorAll(TEX_BTN_SEL).forEach((btn) => {
      bindBtn(btn, 'prefGraphTexBound', (e) => {
        e.stopPropagation();
        const raw = btn.getAttribute('data-pref-graph-tex')
          || btn.getAttribute('data-pref-graph-texture')
          || btn.getAttribute('data-pref-graph-bg-texture');
        onTexture(raw);
      });
    });
  }

  function startBackdropTiltSensor(onSample, onModeChange) {
    const fp = typeof document !== 'undefined' && (document.permissionsPolicy || document.featurePolicy);
    if (fp && typeof fp.allowsFeature === 'function' && fp.allowsFeature('accelerometer') === false) {
      onModeChange('touch', false);
      return null;
    }
    if (typeof root.GravitySensor === 'function') {
      try {
        const gs = new root.GravitySensor({ frequency: 20 });
        const onRead = () => { onModeChange('gravity', true); onSample(-gs.x / 9.81, gs.y / 9.81); };
        const onErr = () => { try { gs.stop(); } catch (_) {} onModeChange('touch', false, true); };
        gs.addEventListener('reading', onRead);
        gs.addEventListener('error', onErr);
        gs.start();
        return () => {
          gs.removeEventListener?.('reading', onRead);
          gs.removeEventListener?.('error', onErr);
          try { gs.stop(); } catch (_) {}
        };
      } catch (_) {}
    }
    if (typeof root.DeviceOrientationEvent !== 'undefined'
        && typeof root.DeviceOrientationEvent.requestPermission !== 'function'
        && typeof root.addEventListener === 'function') {
      let lastOrientTs = 0;
      const onOrient = (ev) => {
        if (ev.gamma == null || ev.beta == null) return;
        const now = Date.now();
        if (now - lastOrientTs < 45) return;
        lastOrientTs = now;
        onModeChange('orientation', true);
        onSample(ev.gamma / 55, (ev.beta - 45) / 55);
      };
      root.addEventListener('deviceorientation', onOrient, { passive: true });
      return () => root.removeEventListener?.('deviceorientation', onOrient);
    }
    return null;
  }

  function sampleBackdropNodes(nodes, pos) {
    const list = Array.isArray(nodes) ? nodes : [];
    let hasRunning = false;
    let allDone = list.length > 0;
    let sampled = list;
    if (list.length > BACKDROP_MAX_SYNC_NODES) {
      const hot = [];
      for (let i = 0; i < list.length; i++) {
        const n = list[i];
        if (n.bucket === 'running') hasRunning = true;
        if (allDone && n.bucket !== 'ok' && !isGhostBucket(n.bucket)) allDone = false;
        if ((resolveBackdropPoolMeta(n)?.prio || 0) >= 3 && (!pos || pos.has(n.key))) hot.push(n);
      }
      if (hot.length >= BACKDROP_MAX_SYNC_NODES) {
        sampled = new Array(BACKDROP_MAX_SYNC_NODES);
        for (let i = 0; i < BACKDROP_MAX_SYNC_NODES; i++) sampled[i] = hot[Math.floor((i * hot.length) / BACKDROP_MAX_SYNC_NODES)];
      } else {
        sampled = hot;
        for (let i = 0; i < BACKDROP_MAX_SYNC_NODES && sampled.length < BACKDROP_MAX_SYNC_NODES; i++) {
          const cand = list[Math.floor((i * list.length) / BACKDROP_MAX_SYNC_NODES)];
          const p = resolveBackdropPoolMeta(cand)?.prio || 0;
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
    return { sampled, hasRunning, allDone };
  }

  const BACKDROP_MAX_POOL_NODES = 36;
  const POOL_INNER_RATIO = 12 / 183;
  const POOL_ELLIPSE_Y = 0.62;
  const POOL_MAX_PIXELS = 65536;
  const POOL_RGB = Object.freeze({
    ok: '69,220,157', active: '152,122,255', review: '252,182,49', heal: '39,232,192',
    need: '255,119,112', blocked: '255,156,66', fail: '253,67,104', sealed: '204,132,255', wait: '86,154,212',
  });
  const POOL_BUCKET_META = Object.freeze({
    running:      { key: 'active',  prio: 5, base: 0.49,  pulse: true },
    recovering:   { key: 'heal',    prio: 4, base: 0.49,  pulse: true },
    recover:      { key: 'heal',    prio: 4, base: 0.49,  pulse: true },
    failed:       { key: 'fail',    prio: 4, base: 0.49,  pulse: true },
    needs_input:  { key: 'need',    prio: 4, base: 0.49,  pulse: true },
    input:        { key: 'need',    prio: 4, base: 0.49,  pulse: true },
    blocked:      { key: 'blocked', prio: 3, base: 0.49,  pulse: true },
    review:       { key: 'review',  prio: 3, base: 0.49,  pulse: true },
    sealed:       { key: 'sealed',  prio: 3, base: 0.49,  pulse: true },
    ok:           { key: 'ok',      prio: 2, base: 0.29,  pulse: false },
    waiting:      { key: 'wait',    prio: 1, base: 0.115, pulse: false },
    waiting_hold: { key: 'wait',    prio: 1, base: 0.115, pulse: false },
    pending:      { key: 'wait',    prio: 1, base: 0.115, pulse: false },
  });
  const poolGradCache = typeof WeakMap === 'function' ? new WeakMap() : null;

  function resolveBackdropPoolMeta(n) {
    if (!n || n.isGhost) return null;
    const vs = typeof G.resolveNodeVisualState === 'function' ? G.resolveNodeVisualState(n) : null;
    if (vs) return vs.isGhost ? null : (POOL_BUCKET_META[vs.colorKey] || null);
    if (isGhostBucket(n.bucket) || isGhostBucket(String(n.status || '').trim().toLowerCase())) return null;
    return POOL_BUCKET_META[n.bucket] || null;
  }

  function getPoolGradient(ctx, key) {
    const rgb = POOL_RGB[key];
    if (!rgb || typeof ctx?.createRadialGradient !== 'function') return null;
    let byKey = poolGradCache ? poolGradCache.get(ctx) : null;
    if (byKey && byKey.has(key)) return byKey.get(key);
    const g = ctx.createRadialGradient(0, 0, POOL_INNER_RATIO, 0, 0, 1);
    g.addColorStop(0, `rgba(${rgb},1)`);
    g.addColorStop(0.51, `rgba(${rgb},0.71)`);
    g.addColorStop(1, `rgba(${rgb},0)`);
    if (poolGradCache) {
      if (!byKey) { byKey = new Map(); poolGradCache.set(ctx, byKey); }
      byKey.set(key, g);
    }
    return g;
  }

  function drawBackdropStatePools(ctx, pools, count, cssW, cssH, backingW, backingH, simTime, power, reducedMotion) {
    if (!ctx || count <= 0 || cssW <= 0 || cssH <= 0 || backingW <= 0 || backingH <= 0) return 0;
    const sx = backingW / cssW;
    const sy = backingH / cssH;
    const pwr = Number.isFinite(power) && power > 0 ? power : 1;
    const prevComp = ctx.globalCompositeOperation;
    const prevAlpha = ctx.globalAlpha;
    ctx.save?.();
    ctx.globalCompositeOperation = 'screen';
    let drawn = 0;
    for (let i = 0; i < count; i++) {
      const p = pools[i];
      const grad = getPoolGradient(ctx, p.key);
      if (!grad) continue;
      const base = (p.pulse && !reducedMotion) ? (p.base + 0.05 * Math.sin(simTime * 1.65 + p.idx)) : p.base;
      const strength = Math.max(0, Math.min(0.9, base * pwr));
      if (strength <= 0.002) continue;
      ctx.globalAlpha = strength;
      ctx.setTransform(sx * p.rad, 0, 0, sy * p.rad * POOL_ELLIPSE_Y, sx * p.cx, sy * p.cy);
      ctx.fillStyle = grad;
      ctx.fillRect(-1.01, -1.01, 2.02, 2.02);
      drawn += 1;
    }
    ctx.restore?.();
    if (prevComp !== undefined) ctx.globalCompositeOperation = prevComp;
    if (prevAlpha !== undefined) ctx.globalAlpha = prevAlpha;
    return drawn;
  }

  function readInitialStatePools() {
    let enabled = true;
    try {
      const saved = root.localStorage?.getItem(LA_POOLS_STORAGE_KEY);
      if (saved !== null && saved !== undefined && saved !== '') enabled = normalizeGraphStatePools(saved);
    } catch (_) {}
    const storeVal = N.store?.getState?.()?.prefs?.graphStatePools;
    if (storeVal !== undefined) enabled = normalizeGraphStatePools(storeVal);
    return enabled;
  }

  function createNoopLivingAsciiGrid() {
    return {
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
      setStatePools(val) {
        const next = normalizeGraphStatePools(val);
        G.currentGraphStatePools = next;
        try { root.localStorage?.setItem(LA_POOLS_STORAGE_KEY, next ? 'true' : 'false'); } catch (_) {}
        return next;
      },
      getStatePools: () => (G.currentGraphStatePools !== undefined ? G.currentGraphStatePools : readInitialStatePools()),
      setBrightness() {}, getBrightness: () => 100,
      getPerfStats: () => ({ draws: 0, backingW: 0, backingH: 0, renderScale: 0, targetFps: 0, sloshSpeed: 0, sloshSplash: 0, sensorMode: 'none', webgl: false, sampledNodes: 0, statePools: false, poolCount: 0, poolBackingW: 0, poolBackingH: 0 }),
      destroy() {},
    };
  }

  function createBackdropPoolController(surface, getMainCanvas, onChange) {
    let enabled = readInitialStatePools();
    let setEpoch = 0;
    let el = null;
    let ctx = null;
    let lastSig = '';
    let count = 0;
    let hasPulsing = false;
    let collectEpoch = 0;
    let drawn = 0;
    const scratch = [];
    G.currentGraphStatePools = enabled;
    let bc = null;
    try {
      if (typeof root.BroadcastChannel === 'function') {
        bc = new root.BroadcastChannel(LA_POOLS_CHANNEL_NAME);
        bc.onmessage = (ev) => {
          if (ev?.data?.graph_state_pools !== undefined) {
            set(ev.data.graph_state_pools, { persist: false, fromServer: true, broadcast: false });
          }
        };
      }
    } catch (_) {}
    const release = () => {
      lastSig = '';
      drawn = 0;
      if (!el) return;
      try { if (el.width !== 0) el.width = 0; if (el.height !== 0) el.height = 0; } catch (_) {}
      if (el.style) el.style.display = 'none';
    };
    const syncAttr = (theme) => surface.setAttribute?.('data-state-pools', (theme !== 'off' && enabled) ? 'on' : 'off');
    const set = (nextVal, opts = {}) => {
      const next = normalizeGraphStatePools(nextVal);
      if (!opts.fromServer) setEpoch += 1;
      enabled = next;
      G.currentGraphStatePools = next;
      try { root.localStorage?.setItem(LA_POOLS_STORAGE_KEY, next ? 'true' : 'false'); } catch (_) {}
      if (!next) { scratch.length = 0; count = 0; hasPulsing = false; collectEpoch += 1; release(); }
      N.ui?.syncGraphStatePoolsControl?.(next);
      if (typeof onChange === 'function') onChange(next);
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphStatePools: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_state_pools: next })).catch(() => {});
      }
      if (opts.broadcast !== false && bc) {
        try { bc.postMessage({ graph_state_pools: next }); } catch (_) {}
      }
      return next;
    };
    const collect = (nodes, pos, originX, originY, cardZoom, cssW, cssH) => {
      collectEpoch += 1;
      if (!enabled || !nodes || !nodes.length || !pos || cssW < 8 || cssH < 8) {
        scratch.length = 0; count = 0; hasPulsing = false;
        return 0;
      }
      const z = Number.isFinite(cardZoom) && cardZoom > 0 ? cardZoom : 1;
      const rad = Math.max(48, Math.min(360, 183 * z));
      const radY = rad * POOL_ELLIPSE_Y;
      let nOut = 0;
      const limit = Math.min(nodes.length, BACKDROP_MAX_SYNC_NODES);
      for (let i = 0; i < limit; i++) {
        const n = nodes[i];
        const meta = resolveBackdropPoolMeta(n);
        if (!meta) continue;
        const b = pos.get(n.key);
        if (!b) continue;
        const cx = originX + (b.x + b.w * 0.5) * z;
        const cy = originY + (b.y + b.h * 0.5) * z;
        if (cx + rad < 0 || cy + radY < 0 || cx - rad > cssW || cy - radY > cssH) continue;
        let slot = scratch[nOut];
        if (!slot) { slot = { prio: 0, key: '', base: 0, pulse: false, cx: 0, cy: 0, rad: 0, idx: 0 }; scratch[nOut] = slot; }
        slot.prio = meta.prio; slot.key = meta.key; slot.base = meta.base; slot.pulse = meta.pulse;
        slot.cx = cx; slot.cy = cy; slot.rad = rad; slot.idx = i;
        nOut += 1;
      }
      scratch.length = nOut;
      if (nOut > 1) scratch.sort((a, b) => (b.prio - a.prio) || (a.idx - b.idx));
      if (nOut > BACKDROP_MAX_POOL_NODES) { nOut = BACKDROP_MAX_POOL_NODES; scratch.length = nOut; }
      count = nOut;
      hasPulsing = false;
      for (let i = 0; i < count; i++) { if (scratch[i].pulse) { hasPulsing = true; break; } }
      return count;
    };
    const render = (isWebGL, ctx2d, cssW, cssH, backingW, backingH, simTime, power, reduced, suppressed) => {
      if (suppressed || !enabled || count <= 0 || cssW < 8 || cssH < 8) { release(); return 0; }
      if (!isWebGL) {
        release();
        drawn = drawBackdropStatePools(ctx2d, scratch, count, cssW, cssH, backingW, backingH, simTime, power, reduced);
        return drawn;
      }
      if (!el) {
        el = document.createElement('canvas');
        el.className = 'living-grid-pools-canvas';
        el.setAttribute?.('aria-hidden', 'true');
        if (el.style) el.style.mixBlendMode = 'screen';
        const main = getMainCanvas?.();
        if (main && main.parentNode === surface && main.nextSibling && typeof surface.insertBefore === 'function') {
          surface.insertBefore(el, main.nextSibling);
        } else {
          surface.appendChild?.(el);
        }
        try { ctx = el.getContext('2d', { alpha: true }); } catch (_) { ctx = null; }
      }
      if (!ctx) return 0;
      const scale = Math.min(0.25, Math.sqrt(POOL_MAX_PIXELS / Math.max(1, cssW * cssH)));
      const pw = Math.max(1, Math.min(Math.round(cssW), Math.round(cssW * scale)));
      const ph = Math.max(1, Math.min(Math.round(cssH), Math.round(cssH * scale)));
      if (el.width !== pw || el.height !== ph) { el.width = pw; el.height = ph; lastSig = ''; }
      if (el.style && el.style.display === 'none') el.style.display = '';
      const staticFrame = !hasPulsing || Boolean(reduced);
      const sig = staticFrame ? `${collectEpoch}|${pw}x${ph}|${power.toFixed(3)}` : '';
      if (staticFrame && sig === lastSig) return drawn;
      ctx.setTransform(1, 0, 0, 1, 0, 0);
      ctx.clearRect(0, 0, pw, ph);
      drawn = drawBackdropStatePools(ctx, scratch, count, cssW, cssH, pw, ph, simTime, power, reduced);
      lastSig = staticFrame ? sig : '';
      return drawn;
    };
    return {
      get: () => enabled,
      epoch: () => setEpoch,
      set, syncAttr, collect, render, release,
      hydrate: (d, atEpoch) => {
        if (atEpoch !== setEpoch) return;
        const raw = d?.graph_state_pools ?? d?.graphStatePools;
        if (raw !== undefined) set(raw, { persist: false, fromServer: true, broadcast: false });
      },
      stats: () => ({ poolCount: drawn, poolBackingW: el?.width || 0, poolBackingH: el?.height || 0 }),
      destroy: () => {
        release();
        scratch.length = 0; count = 0;
        try { bc?.close(); } catch (_) {}
        bc = null;
        if (el) { if (typeof el.remove === 'function') el.remove(); else el.parentNode?.removeChild?.(el); }
        el = null; ctx = null;
      },
    };
  }

  Object.assign(G, {
    LA_CELL_W, LA_CELL_H, LA_BINS, LA_RAMP, LA_FONT5X7, LA_WEIGHTS, LA_THEMES,
    BACKDROP_NODE_PRIO, BACKDROP_MAX_SYNC_NODES, BACKDROP_MAX_POOL_NODES,
    getLivingAsciiAtlas, resolveElementSpectrum, resolveThemeRgb,
    getGraphBgTexture, setGraphBgTexture, syncTextureButtons,
    syncBackdropSettingsButtons, bindBackdropPrefControls, startBackdropTiltSensor, sampleBackdropNodes,
    createGlProgram, drawBackdropCanvas2D, drawBackdropStatePools, resetStrokeBins, drawGyroCore,
    createNoopLivingAsciiGrid, createBackdropPoolController,
  });
})(window);
