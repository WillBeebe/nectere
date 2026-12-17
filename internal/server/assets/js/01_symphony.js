(function(root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  // Chamber score in D. Four arpeggio steps fit one 64-symbol phrase at
  // normal speed. All the symbols in each step influence the melody.
  const rate = 32000, tau = 2 * Math.PI;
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

  // Each table describes one period, not a sample of an exchange.
  // Bowed strings have more upper partials than the winds. A pair of
  // slightly detuned desks and slow, independent vibrato soften the attack.
  function wave(partials) {
    return Float32Array.from({length:4096}, (_, i) =>
      partials.reduce((y, a, h) => y + a * Math.sin(tau * i * (h+1) / 4096), 0));
  }
  const voices = {
    strings:wave([.76,.27,.17,.09,.045,.04,.026,.017]),
    cello:wave([.72,.38,.14,.12,.06,.025]),
    flute:wave([.93,.08,.035]),
    horn:wave([.86,.29,.11,.025]),
    harp:wave([.89,.19,.09,.045]),
  };

  function note(l, r, at, midi, instrument, gain, pan, length, detune=0) {
    const pluck = instrument === 'harp', table = voices[instrument];
    const step = 4096 * 440 / rate * 2 ** ((midi-69+detune)/12);
    const start = Math.round(at*rate), count = Math.min(l.length-start, Math.floor(length*rate));
    const left = gain * Math.sqrt((1-pan)/2), right = gain * Math.sqrt((1+pan)/2);
    const attack = rate * (pluck ? .006 : instrument === 'strings' ? .17 : .07);
    const vibrato = tau * (4.55 + (midi%5)*.13) / rate;
    let phase = 0;
    for (let i=0; i<count; i++) {
      const t = i/count, a = Math.min(1, i/attack);
      const env = pluck ? a*(1-t)**4 : a*a*(3-2*a)*(1-t*t)**2;
      const y = table[phase & 4095] * env;
      phase += step * (pluck ? 1 : 1 + .0026*a*Math.sin(vibrato*i+pan));
      l[start+i] += left*y;
      r[start+i] += right*y;
    }
  }
  function phrase(ctx, symbols, seconds, bar, role, kind) {
    const clip = ctx.createBuffer(2, Math.ceil(rate*(seconds+1.25)), rate);
    const l = clip.getChannelData(0), r = clip.getChannelData(1);
    const chord = harmony[Object.hasOwn(cadences,kind) ? cadences[kind] : Math.floor(bar/2)%4];
    const sustain = seconds + .92;
    const level = Math.min(1, Math.sqrt(seconds/.48));
    note(l,r,0,chord[0],'cello',.15*level,-.16,sustain);
    note(l,r,.012,chord[1],'strings',.095*level,-.64,sustain,-.047);
    note(l,r,.028,chord[2],'strings',.091*level,.59,sustain,.034);
    note(l,r,.039,chord[4],'strings',.065*level,-.28,sustain,-.025);
    note(l,r,.019,chord[1],'strings',.066*level,.38,sustain,.05);
    const figure = Object.hasOwn(figures, kind) ? figures[kind] : null;
    const steps = figure?.length || Math.min(4, Math.max(1, Math.round(seconds/.128)));
    const solo = role === 'ada' ? 'flute' : role === 'gateway' ? 'horn'
      : role === 'reader' ? 'strings' : role === 'calculator' ? 'harp' : bar%2 ? 'flute' : 'horn';
    for (let i=0; i<steps; i++) {
      const start = Math.floor(i*symbols.length/steps), end = Math.floor((i+1)*symbols.length/steps);
      let hash = 2166136261;
      for (let j=start; j<end; j++) hash = Math.imul(hash ^ symbols[j], 16777619);
      const degree = figure ? figure[i] : ((hash>>>0) + i + bar) % 5;
      const at = i*seconds/steps;
      const high = chord[degree+1]+12;
      note(l,r,at,high,'harp',.116*level*(i%2 ? .7:1),-.5+i*.21,.81);
      if (!i || (i===2 && steps>=3)) {
        const pitch = chord[degree+1] + (solo === 'flute' ? 12 : 0);
        note(l,r,at,pitch,solo,.126*level,solo === 'flute' ? .4 : -.24,.66);
      }
    }
    // A small diffuse room. The tail rings across the next handoff without
    // slowing the token cursor or shifting instrument pitch on speed changes.
    for (let i=3001; i<l.length; i++) {
      l[i] += .14*r[i-2083]+.085*l[i-2953];
      r[i] += .12*l[i-1877]+.091*r[i-3001];
    }
    return clip;
  }
  N.symphony = {phrase};
})(window);
