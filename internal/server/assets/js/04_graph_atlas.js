(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    LA_BINS, LA_CELL_H, LA_CELL_W, LA_FONT5X7, LA_RAMP, LA_TEX_STORAGE_KEY,
    LA_THEMES, LA_WEIGHTS, cachedLivingAtlases, normalizeGraphBgTexture, normalizeGraphBgTheme, rgbA,
  } = G;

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
    const entry = LA_THEMES[normalizeGraphBgTheme(themeId)] || LA_THEMES.krypton;
    if (!entry.colors) return null;
    const live = entry.elKey && N.fmt?.ELEMENT_PLASMA?.[entry.elKey]?.colors;
    const cols = Array.isArray(live) && live.length >= 3 ? live : entry.colors;
    return [
      parseCssRgb(cols[0], [0.204, 0.827, 0.6]),
      parseCssRgb(cols[1], [0.753, 0.518, 0.988]),
      parseCssRgb(cols[2], [0.941, 0.992, 0.957]),
    ];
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
  function getLivingAsciiAtlas(texture = 'strokes') {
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

  function drawBackdropCanvas2D(ctx2d, st) {
    const {
      baseBg, cssW, cssH, dpr, zoom, curWindAng, simTime, light, curBright,
      curPri, curSec, lut2d, strokeBins, originX, originY,
      sloshX, sloshY, sloshAdvX, sloshAdvY, sloshWavePhase, sloshSpeed, sloshSplash,
      mouseX, mouseY, mouseEnergy, texture, activeAtlas,
    } = st;
    ctx2d.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx2d.fillStyle = `rgb(${Math.round(baseBg[0] * 255)},${Math.round(baseBg[1] * 255)},${Math.round(baseBg[2] * 255)})`;
    ctx2d.fillRect(0, 0, cssW, cssH);
    const stepX = Math.max(10, Math.round(12 * zoom));
    const stepY = Math.max(13, Math.round(16 * zoom));
    const wx = Math.cos(curWindAng);
    const wy = Math.sin(curWindAng);
    const t = simTime * 0.14;
    const brGain = curBright > 1 ? (1 + (curBright - 1) * 0.38) : 1;
    const lMul = light ? 0.72 : 1;
    for (let bi = 0; bi < 16; bi++) {
      const fv = (bi + 0.5) / 16;
      const mixS = Math.min(1, fv * 0.55);
      const cr = Math.min(255, Math.round(((curPri[0] * (1 - mixS) + curSec[0] * mixS) * lMul * brGain) * 255));
      const cg = Math.min(255, Math.round(((curPri[1] * (1 - mixS) + curSec[1] * mixS) * lMul * brGain) * 255));
      const cb = Math.min(255, Math.round(((curPri[2] * (1 - mixS) + curSec[2] * mixS) * lMul * brGain) * 255));
      const alpha = Math.max(0.03, Math.min(1, (light ? (0.14 + 0.32 * fv) : (0.18 + 0.46 * fv)) * curBright)).toFixed(2);
      lut2d[bi] = `rgba(${cr},${cg},${cb},${alpha})`;
    }
    const sloshMag = Math.hypot(sloshX, sloshY);
    const sloshAng = sloshMag > 0.02 ? Math.atan2(sloshY, sloshX) : curWindAng;
    const invW = 1 / Math.max(1, cssW);
    const invH = 1 / Math.max(1, cssH);
    ctx2d.lineCap = 'round';
    const isStrokes = texture === 'strokes' || !activeAtlas?.spans;
    if (isStrokes) for (let bi = 0; bi < 16; bi++) strokeBins[bi].length = 0;
    let lastFill = '';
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
        const bi = Math.min(15, (v * 16) | 0);
        if (isStrokes) {
          const len = (2.2 + v * 3.6) * zoom;
          const dx = Math.cos(ang) * len;
          const dy = Math.sin(ang) * len;
          strokeBins[bi].push(x - dx, y - dy, x + dx, y + dy);
        } else {
          const colCss = lut2d[bi];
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
          if (colCss !== lastFill) { ctx2d.fillStyle = colCss; lastFill = colCss; }
          for (let si = 0; si < glyphSpans.length; si++) {
            const sp = glyphSpans[si];
            ctx2d.fillRect(bx + sp[0] * dot, by + sp[1] * dot, sp[2] * dot, dot);
          }
        }
      }
    }
    if (isStrokes) {
      for (let bi = 0; bi < 16; bi++) {
        const segs = strokeBins[bi];
        if (!segs.length) continue;
        ctx2d.strokeStyle = lut2d[bi];
        ctx2d.lineWidth = Math.max(1, (0.9 + ((bi + 0.5) / 16) * 1.1) * zoom);
        ctx2d.beginPath();
        for (let i = 0; i < segs.length; i += 4) { ctx2d.moveTo(segs[i], segs[i + 1]); ctx2d.lineTo(segs[i + 2], segs[i + 3]); }
        ctx2d.stroke();
      }
    }
  }

  function fillRadialHalo(ctx, cx, cy, r, stops) {
    const g = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
    for (let i = 0; i < stops.length; i++) g.addColorStop(stops[i][0], stops[i][1]);
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(cx, cy, r, 0, Math.PI * 2);
    ctx.fill();
  }

  function drawGyroCore(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t) {
    ctx.save();
    if (spec.coreType === 'nova') {
      const r = s * (0.21 + 0.012 * Math.sin(t * 2.4));
      fillRadialHalo(ctx, cx, cy, r * 2.15, [[0, rgbA(core, 0.94)], [0.35, rgbA(c2, 0.56)], [0.7, rgbA(c1, 0.22)], [1, rgbA(c1, 0)]]);
      const d = r * 0.27 * Math.SQRT1_2;
      ctx.beginPath();
      ctx.moveTo(cx, cy - r); ctx.lineTo(cx + d, cy - d); ctx.lineTo(cx + r, cy); ctx.lineTo(cx + d, cy + d);
      ctx.lineTo(cx, cy + r); ctx.lineTo(cx - d, cy + d); ctx.lineTo(cx - r, cy); ctx.lineTo(cx - d, cy - d);
      ctx.closePath();
      const body = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
      body.addColorStop(0, coreHex); body.addColorStop(0.48, rgbA(c2, 0.98)); body.addColorStop(1, rgbA(c1, 0.92));
      ctx.fillStyle = body; ctx.fill();
    } else if (spec.coreType === 'bolt') {
      fillRadialHalo(ctx, cx, cy, s * 0.36, [[0, rgbA(core, 0.9)], [0.42, rgbA(c2, 0.52)], [0.75, rgbA(c1, 0.2)], [1, rgbA(c1, 0)]]);
      const [w, h] = [s * 0.36, s * 0.56];
      const [x0, y0] = [cx - w * 0.5, cy - h * 0.5];
      ctx.beginPath();
      ctx.moveTo(x0 + 0.58 * w, y0); ctx.lineTo(x0, y0 + 0.56 * h); ctx.lineTo(x0 + 0.45 * w, y0 + 0.56 * h);
      ctx.lineTo(x0 + 0.36 * w, y0 + h); ctx.lineTo(x0 + w, y0 + 0.42 * h); ctx.lineTo(x0 + 0.54 * w, y0 + 0.42 * h);
      ctx.closePath();
      const grad = ctx.createLinearGradient(cx, y0, cx, y0 + h);
      grad.addColorStop(0, coreHex); grad.addColorStop(0.5, rgbA(c2, 0.98)); grad.addColorStop(1, rgbA(c1, 0.94));
      ctx.fillStyle = grad; ctx.fill();
      ctx.lineWidth = Math.max(0.5, s * 0.018); ctx.strokeStyle = rgbA(core, 0.82); ctx.stroke();
    } else if (spec.coreType === 'starburst') {
      const r = s * 0.2;
      fillRadialHalo(ctx, cx, cy, r * 2.0, [[0, rgbA(core, 0.88)], [0.38, rgbA(c2, 0.5)], [0.74, rgbA(c1, 0.2)], [1, rgbA(c1, 0)]]);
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
      fillRadialHalo(ctx, cx, cy, r * 3.3, [[0, rgbA(core, 0.94)], [0.36, rgbA(c1, 0.56)], [1, rgbA(c1, 0)]]);
      const body = ctx.createRadialGradient(cx - r * 0.28, cy - r * 0.28, r * 0.1, cx, cy, r);
      body.addColorStop(0, coreHex); body.addColorStop(0.55, rgbA(c1, 1)); body.addColorStop(1, rgbA(c1, 0.85));
      ctx.fillStyle = body; ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fill();
    }
    ctx.restore();
  }

  Object.assign(G, {
    getLivingAsciiAtlas, resolveElementSpectrum, resolveThemeRgb,
    getGraphBgTexture, setGraphBgTexture, syncTextureButtons,
    createGlProgram, drawBackdropCanvas2D, drawGyroCore,
  });
})(window);
