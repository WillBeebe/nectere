(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    LA_BINS, LA_CELL_H, LA_CELL_W, LA_FONT5X7, LA_RAMP, LA_TEX_STORAGE_KEY,
    LA_THEMES, LA_WEIGHTS, cachedLivingAtlases, normalizeGraphBgTexture, normalizeGraphBgTheme,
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

  function getLivingAsciiAtlas(texture = 'strokes') {
    const normTex = normalizeGraphBgTexture(texture);
    if (cachedLivingAtlases.has(normTex)) return cachedLivingAtlases.get(normTex);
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

  function setGraphBgTexture(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    G.currentGraphBgTexture = next;
    try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
    if (N.livingGrid && typeof N.livingGrid.setTexture === 'function') {
      return N.livingGrid.setTexture(next, opts);
    }
    if (typeof document !== 'undefined' && typeof document.querySelectorAll === 'function') {
      document.querySelectorAll('[data-pref-graph-tex], [data-pref-graph-texture], [data-pref-graph-bg-texture]').forEach((btn) => {
        const raw = btn.getAttribute('data-pref-graph-tex')
          || btn.getAttribute('data-pref-graph-texture')
          || btn.getAttribute('data-pref-graph-bg-texture');
        const isOn = normalizeGraphBgTexture(raw) === next;
        btn.classList.toggle('active', isOn);
        btn.setAttribute('aria-pressed', String(isOn));
      });
    }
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
      const probe = el._laProbe || (() => {
        const d = document.createElement('span');
        d.style.cssText = 'position:absolute;width:0;height:0;visibility:hidden;pointer-events:none;';
        el.appendChild(d);
        el._laProbe = d;
        return d;
      })();
      probe.style.color = `var(${varName})`;
      const col = root.getComputedStyle(probe).color;
      return parseCssRgb(col, fallback);
    } catch (_) {
      return fallback;
    }
  }


  Object.assign(G, {
    getLivingAsciiAtlas, resolveElementSpectrum, resolveThemeRgb,
    getGraphBgTexture, setGraphBgTexture,
  });
})(window);
