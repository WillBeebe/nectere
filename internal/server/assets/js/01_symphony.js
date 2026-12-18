(function(root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  // Chamber score in D. Four arpeggio steps fit one 64-symbol phrase at
  // normal speed. All the symbols in each step influence the melody.
  const rate = 32000, tau = 2 * Math.PI, invTau256 = 256 / tau;
  const harmony = [
    [38, 57, 62, 64, 66, 69, 74], // D add 9
    [35, 54, 59, 62, 66, 69, 71], // B minor 7
    [31, 55, 59, 62, 66, 69, 74], // G major 9
    [33, 52, 57, 61, 64, 69, 71], // A add 9
  ];
  const cadences = {running:0, waiting:2, blocked:3, failed:1, cancelled:1, skipped:3, completed:0};
  const figures = {
    running:[0,1,3], waiting:[3,2], blocked:[0,2,1], failed:[4,2,1,0],
    cancelled:[3,0], skipped:[2,3], completed:[1,3,4,5],
  };

  // Lazy-initialized wavetables (5x4096) and 256-entry sine table for vibrato.
  // Each table describes one period, not a sample of an exchange.
  let voices = null;
  let sinTable = null;
  function wave(partials) {
    const out = new Float32Array(4096);
    const pLen = partials.length;
    const baseStep = tau / 4096;
    for (let i = 0; i < 4096; i++) {
      let y = 0;
      const theta = baseStep * i;
      for (let h = 0; h < pLen; h++) y += partials[h] * Math.sin(theta * (h + 1));
      out[i] = y;
    }
    return out;
  }
  function ensureTables() {
    if (voices) return;
    sinTable = new Float32Array(256);
    for (let i = 0; i < 256; i++) sinTable[i] = Math.sin(tau * i / 256);
    voices = {
      strings: wave([.76,.27,.17,.09,.045,.04,.026,.017]),
      cello: wave([.72,.38,.14,.12,.06,.025]),
      flute: wave([.93,.08,.035]),
      horn: wave([.86,.29,.11,.025]),
      harp: wave([.89,.19,.09,.045]),
    };
  }

  function notePluck(l, r, start, count, table, step, left, right, attack) {
    const invCount = 1 / count;
    const invAttack = attack > 0 ? 1 / attack : 1;
    const atkEnd = Math.min(count, Math.ceil(attack));
    let phase = 0;
    let i = 0;
    for (; i < atkEnd; i++) {
      const om = 1 - i * invCount;
      const om2 = om * om;
      const y = table[phase & 4095] * (i * invAttack) * om2 * om2;
      phase += step;
      const idx = start + i;
      l[idx] += left * y;
      r[idx] += right * y;
    }
    for (; i < count; i++) {
      const om = 1 - i * invCount;
      const om2 = om * om;
      const y = table[phase & 4095] * om2 * om2;
      phase += step;
      const idx = start + i;
      l[idx] += left * y;
      r[idx] += right * y;
    }
  }

  function noteBowed(l, r, start, count, table, step, left, right, attack, vibStep, vibStart) {
    const invCount = 1 / count;
    const invAttack = attack > 0 ? 1 / attack : 1;
    const atkEnd = Math.min(count, Math.ceil(attack));
    const sTab = sinTable;
    let phase = 0;
    let vibPhase = vibStart;
    let i = 0;
    for (; i < atkEnd; i++) {
      const t = i * invCount;
      const a = i * invAttack;
      const om2 = 1 - t * t;
      const y = table[phase & 4095] * a * a * (3 - 2 * a) * om2 * om2;
      phase += step * (1 + .0026 * a * sTab[vibPhase & 255]);
      vibPhase += vibStep;
      const idx = start + i;
      l[idx] += left * y;
      r[idx] += right * y;
    }
    for (; i < count; i++) {
      const t = i * invCount;
      const om2 = 1 - t * t;
      const y = table[phase & 4095] * om2 * om2;
      phase += step * (1 + .0026 * sTab[vibPhase & 255]);
      vibPhase += vibStep;
      const idx = start + i;
      l[idx] += left * y;
      r[idx] += right * y;
    }
  }

  function note(l, r, at, midi, instrument, gain, pan, length, detune = 0, baseOffset = 0, limit = l.length) {
    const start = baseOffset + Math.round(at * rate);
    if (start < 0 || start >= limit) return;
    const count = Math.min(limit - start, Math.floor(length * rate));
    if (count <= 0) return;
    const table = voices[instrument];
    const step = 4096 * 440 / rate * Math.pow(2, (midi - 69 + detune) / 12);
    const left = gain * Math.sqrt((1 - pan) * 0.5);
    const right = gain * Math.sqrt((1 + pan) * 0.5);
    if (instrument === 'harp') {
      notePluck(l, r, start, count, table, step, left, right, rate * .006);
      return;
    }
    const attack = rate * (instrument === 'strings' ? .17 : .07);
    const vibStep = (4.55 + (midi % 5) * .13) * 256 / rate;
    let vibStart = (pan * invTau256) % 256;
    if (vibStart < 0) vibStart += 256;
    noteBowed(l, r, start, count, table, step, left, right, attack, vibStep, vibStart);
  }

  // A small diffuse room. Linear feedback allows one shared pass across mixed phrases.
  function reverb(l, r, start = 0, end = l.length) {
    const base = start > 0 ? (start | 0) : 0;
    const stop = Math.min(l.length, r.length, end | 0);
    const from = Math.max(base + 3001, 3001);
    for (let i = from; i < stop; i++) {
      l[i] += .14 * r[i - 2083] + .085 * l[i - 2953];
      r[i] += .12 * l[i - 1877] + .091 * r[i - 3001];
    }
  }

  function phraseInto(l, r, startOffset, symbols, seconds, bar, role, kind, skipReverb, gainScale = 1) {
    ensureTables();
    const base = startOffset | 0;
    const durSamples = Math.ceil(rate * (seconds + 1.25));
    const end = Math.min(l.length, r.length, base + durSamples);
    if (end <= base || end <= 0) return;
    const chord = harmony[Object.hasOwn(cadences, kind) ? cadences[kind] : Math.floor(bar / 2) % 4];
    const sustain = seconds + .92;
    const level = Math.min(1, Math.sqrt(seconds / .48)) * gainScale;
    note(l, r, 0, chord[0], 'cello', .15 * level, -.16, sustain, 0, base, end);
    note(l, r, .012, chord[1], 'strings', .095 * level, -.64, sustain, -.047, base, end);
    note(l, r, .028, chord[2], 'strings', .091 * level, .59, sustain, .034, base, end);
    note(l, r, .039, chord[4], 'strings', .065 * level, -.28, sustain, -.025, base, end);
    note(l, r, .019, chord[1], 'strings', .066 * level, .38, sustain, .05, base, end);
    const figure = Object.hasOwn(figures, kind) ? figures[kind] : null;
    const steps = figure?.length || Math.min(4, Math.max(1, Math.round(seconds / .128)));
    const solo = role === 'ada' ? 'flute' : role === 'gateway' ? 'horn'
      : role === 'reader' ? 'strings' : role === 'calculator' ? 'harp' : bar % 2 ? 'flute' : 'horn';
    const symLen = symbols ? symbols.length : 0;
    for (let i = 0; i < steps; i++) {
      const sStart = Math.floor(i * symLen / steps), sEnd = Math.floor((i + 1) * symLen / steps);
      let hash = 2166136261;
      for (let j = sStart; j < sEnd; j++) hash = Math.imul(hash ^ symbols[j], 16777619);
      const degree = figure ? figure[i] : ((hash >>> 0) + i + bar) % 5;
      const at = i * seconds / steps;
      const high = chord[degree + 1] + 12;
      note(l, r, at, high, 'harp', .116 * level * (i % 2 ? .7 : 1), -.5 + i * .21, .81, 0, base, end);
      if (!i || (i === 2 && steps >= 3)) {
        const pitch = chord[degree + 1] + (solo === 'flute' ? 12 : 0);
        note(l, r, at, pitch, solo, .126 * level, solo === 'flute' ? .4 : -.24, .66, 0, base, end);
      }
    }
    if (!skipReverb) reverb(l, r, base, end);
  }

  function phrase(ctx, symbols, seconds, bar, role, kind) {
    const clip = ctx.createBuffer(2, Math.ceil(rate * (seconds + 1.25)), rate);
    const l = clip.getChannelData(0), r = clip.getChannelData(1);
    phraseInto(l, r, 0, symbols, seconds, bar, role, kind, false, 1);
    return clip;
  }

  N.symphony = { phrase, phraseInto, reverb };
})(window);
