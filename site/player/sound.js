'use strict';

// A slowed, concert-pitch preview of Fari's source spelling (wire/score/acoustic.go).
const FariSound = (() => {
  const byteMs = 60;
  const utf8 = new TextEncoder();
  const scale = [48, 50, 52, 53, 55, 57, 59, 60, 62, 64, 65, 67, 69, 71, 72, 74];

  function hz(symbol) {
    if (!Number.isInteger(symbol) || symbol < 0 || symbol > 63) return 0;
    // C3, D Dorian through D5, then quarter tones. Match wire/notation/sound.go.
    const midi = scale[symbol] ?? 74 + (symbol - 15) / 2;
    return Math.round(440000 * 2 ** ((midi - 69) / 12)) / 1000;
  }

  function score(text) {
    const cells = [];
    let ms = 0;
    let beat = 0;
    function add(from, to, left, right, lengthMs, level) {
      cells.push({ start: ms / 1000, duration: lengthMs / 1000, from, to, left, right, level });
      ms += lengthMs;
    }

    // Exact glyphs count even inside comments and quotes. All bytes of a Unicode
    // character share its UTF-16 range so the cursor never splits a surrogate pair.
    for (const match of text.matchAll(/<([0-5]\d|6[0-3])>|./gsu)) {
      const [char, glyph] = match;
      const from = match.index;
      const to = from + char.length;
      if (glyph !== undefined) {
        add(from, to, Number(glyph), null, 300, 1);
        beat = 0;
        continue;
      }
      const newline = char === '\n' || (char === '\r' && text[to] !== '\n');
      const ascii = char.charCodeAt(0);
      const bytes = ascii < 128 ? [ascii] : utf8.encode(char);
      for (const byte of bytes) {
        // Swell over sixteen notes and accent every fourth. Quantize for buffer reuse.
        const pulse = 8 + Math.round(3 * Math.sin(beat * Math.PI / 8)) + (beat % 4 === 0 ? 3 : 0);
        const level = newline ? 1 : /\s/.test(char) ? 3 : pulse;
        add(from, to, byte >> 4, byte & 15, newline ? 180 : byteMs, level / 16);
        beat = newline ? 0 : beat + 1;
      }
    }
    return { cells, duration: ms / 1000 };
  }

  function buffer(ctx, cell, speed = 1) {
    const rate = ctx.sampleRate;
    const frames = Math.round(rate * cell.duration / speed);
    const audio = ctx.createBuffer(2, frames, rate);
    const left = audio.getChannelData(cell.voice === 'b' ? 1 : 0);
    const right = audio.getChannelData(cell.voice === 'b' ? 0 : 1);
    const glyph = cell.right === null;
    // Let a line break breathe after its first byte-length of sound.
    const last = (glyph ? frames : Math.round(rate * byteMs / 1000 / speed)) - 1;
    const a = 2 * Math.PI * hz(cell.left) / rate;
    const b = 2 * Math.PI * hz(cell.right) / rate;
    const volume = cell.level * (glyph ? 0.42 : 0.28);
    const decay = glyph && cell.left === 0 ? 5 : 2.4;
    for (let i = 1; i < last; i++) {
      const u = i / last;
      const attack = 1 - Math.exp(-380 * i / rate);
      const gain = volume * attack * Math.exp(-decay * u) * Math.min(1, (1 - u) * 5);
      // The upper partials fade first, leaving a rounded, gently panned pluck.
      const bright = Math.exp(-5 * u);
      const x = Math.sin(a * i) + bright * 0.24 * Math.sin(2 * a * i);
      const y = Math.sin(b * i) + bright * 0.13 * Math.sin(3 * b * i);
      left[i] = gain * (x + 0.55 * y);
      right[i] = gain * (y + 0.55 * x);
    }
    return audio;
  }

  return { score, hz, buffer };
})();

if (typeof module !== 'undefined' && module.exports) module.exports = FariSound;
