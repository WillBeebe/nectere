// Run with node --test site/test_sound.cjs
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { score, hz, buffer } = require('./player/sound.js');

test('the concert scale matches Fari at octave and quarter-tone boundaries', () => {
  assert.deepEqual([0, 1, 12, 15, 16, 39, 63].map(hz),
    [130.813, 146.832, 440, 587.33, 604.54, 1174.659, 2349.318]);
  assert.equal(hz(null), 0);
});

test('source spelling preserves exact glyphs everywhere and splits other bytes across voices', () => {
  const { cells } = score('a#<00>"<63>"<64>');
  assert.deepEqual(cells.map(c => [c.left, c.right]), [
    [6, 1], [2, 3], [0, null], [2, 2], [63, null], [2, 2],
    [3, 12], [3, 6], [3, 4], [3, 14],
  ]);
});

test('each UTF-8 byte keeps the full UTF-16 character range', () => {
  const { cells } = score('é🎵<08>x');
  assert.deepEqual(cells.map(c => [c.from, c.to]), [
    [0, 1], [0, 1], [1, 3], [1, 3], [1, 3], [1, 3], [3, 7], [7, 8],
  ]);
  assert.deepEqual(cells.slice(0, 6).map(c => (c.left << 4) | c.right), [...Buffer.from('é🎵')]);
});

test('timing, accents and rests are deterministic', () => {
  assert.deepEqual(score(''), { cells: [], duration: 0 });
  const { cells, duration } = score('ab <08>\nx');
  assert.deepEqual(cells.map(c => c.start), [0, 0.06, 0.12, 0.18, 0.48, 0.66]);
  assert.deepEqual(cells.map(c => c.duration), [0.06, 0.06, 0.06, 0.3, 0.18, 0.06]);
  assert.equal(duration, 0.72);
  assert.ok(cells[0].level > cells[1].level && cells[1].level > cells[2].level);
  assert.equal(cells[3].level, 1);
  assert.equal(cells[0].level, cells[5].level);
  assert.ok(cells.every(c => c.level > 0 && c.level <= 1 && Number.isInteger(c.level * 16)));
});

const ctx = {
  sampleRate: 48000,
  createBuffer(count, frames, rate) {
    assert.equal(count, 2);
    assert.equal(rate, this.sampleRate);
    const data = Array.from({ length: count }, () => new Float32Array(frames));
    return { getChannelData: index => data[index] };
  },
};

test('changing speed preserves concert pitch, stereo pan and silent endpoints', () => {
  const [note] = score('<12>').cells;
  for (const speed of [0.5, 1, 2]) {
    const audio = buffer(ctx, note, speed);
    const left = audio.getChannelData(0);
    const right = audio.getChannelData(1);
    assert.equal(left.length, Math.round(0.3 * ctx.sampleRate / speed));
    assert.ok(left.every(v => Math.abs(v) < 1));
    assert.equal(left[0], 0);
    assert.equal(left.at(-1), 0);
    assert.ok(right[12] > 0 && right[12] < left[12]);
    const cycles = left.filter((v, i) => v > 0 && left[i - 1] <= 0).length;
    assert.equal(cycles, 440 * 0.3 / speed);
  }
});

test('level scales the rendered samples and the line break ends with a rest', () => {
  const [note, newline] = score('a\n').cells;
  const voice = cell => buffer(ctx, cell).getChannelData(1);
  const normal = voice(note);
  const quiet = voice({ ...note, level: note.level / 2 });
  assert.ok(normal[30] > 0);
  assert.equal(quiet[30], normal[30] / 2);
  const rest = voice(newline);
  assert.ok(rest[30] > 0);
  assert.ok(rest.slice(normal.length).every(v => v === 0));
});

test('an echo by the other speaker switches the lead stereo channel', () => {
  const [note] = score('<05>').cells;
  const call = buffer(ctx, { ...note, voice: 'a' });
  const echo = buffer(ctx, { ...note, voice: 'b' });
  assert.deepEqual(call.getChannelData(0), echo.getChannelData(1));
  assert.deepEqual(call.getChannelData(1), echo.getChannelData(0));
});
