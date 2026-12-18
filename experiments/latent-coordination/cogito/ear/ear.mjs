// Local inference for one complete utterance, mirroring pilot.py. No audio I/O.
import { data, threshold } from "./digits.mjs";

const N = 512, WINDOW = 400, HOP = 160, BANDS = 20, STEPS = 16;
const hann = Float32Array.from({length: WINDOW},
  (_, i) => .5 - .5 * Math.cos(2 * Math.PI * i / (WINDOW - 1)));
const cos = Float64Array.from({length: N / 2}, (_, i) => Math.cos(2 * Math.PI * i / N));
const sin = Float64Array.from({length: N / 2}, (_, i) => -Math.sin(2 * Math.PI * i / N));
const reversed = new Uint16Array(N);
for (let i = 1; i < N; i++) reversed[i] = (reversed[i >> 1] >> 1) | ((i & 1) << 8);

// Keep only nonzero coefficients in each triangular mel filter.
const low = Math.log1p(80 / 700), high = Math.log1p(7600 / 700);
const hz = Array.from({length: BANDS + 2},
  (_, i) => 700 * Math.expm1(low + (high - low) * i / (BANDS + 1)));
const filters = Array.from({length: BANDS}, (_, j) => {
  const values = [];
  for (let k = 0; k <= N / 2; k++) {
    const f = k * 16000 / N;
    const w = Math.min((f - hz[j]) / (hz[j + 1] - hz[j]), (hz[j + 2] - f) / (hz[j + 2] - hz[j + 1]));
    if (w > 0) values.push(k, Math.fround(w));
  }
  return values;
});

function unpack() {
  const bytes = Uint8Array.from(atob(data), c => c.charCodeAt(0));
  if (bytes.length !== 7879 * 4) throw Error("Unexpected digit weights");
  const view = new DataView(bytes.buffer);
  return Float32Array.from({length: 7879}, (_, i) => view.getFloat32(i * 4, true));
}
const weights = unpack();

// Window, zero-pad and run a radix-2 FFT. Return the power bins in re.
function spectrum(pcm, offset, re, im) {
  re.fill(0);
  im.fill(0);
  for (let j = 0; j < WINDOW; j++) re[reversed[j]] = Math.fround(pcm[offset + j] * hann[j]);
  for (let span = 2; span <= N; span *= 2) {
    const half = span / 2;
    for (let start = 0; start < N; start += span) {
      for (let j = 0; j < half; j++) {
        const a = start + j, b = a + half, k = j * N / span;
        const x = cos[k] * re[b] - sin[k] * im[b];
        const y = sin[k] * re[b] + cos[k] * im[b];
        re[b] = re[a] - x;
        im[b] = im[a] - y;
        re[a] += x;
        im[a] += y;
      }
    }
  }
  for (let k = 0; k <= N / 2; k++) re[k] = re[k] ** 2 + im[k] ** 2;
}

function features(pcm) {
  if (!pcm || pcm.length < WINDOW) return null;
  let peak = 0;
  for (let i = 0; i < pcm.length; i++) peak = Math.max(peak, Math.abs(pcm[i]));
  if (!Number.isFinite(peak) || peak < .005) return null;
  const energies = new Float64Array(1 + Math.floor((pcm.length - WINDOW) / HOP));
  let maxEnergy = 0;
  for (let i = 0; i < energies.length; i++) {
    let s = 0;
    for (let j = 0; j < WINDOW; j++) s += pcm[i * HOP + j] ** 2;
    energies[i] = s;
    maxEnergy = Math.max(maxEnergy, s);
  }
  if (!maxEnergy) return null;
  let first = 0, last = energies.length - 1;
  while (energies[first] <= .001 * maxEnergy) first++;
  while (energies[last] <= .001 * maxEnergy) last--;
  first = Math.max(0, first - 1);
  last = Math.min(energies.length - 1, last + 1);

  const count = last - first + 1;
  const re = new Float64Array(N), im = new Float64Array(N);
  const log = new Float64Array(count * BANDS);
  let scale = 1e-8;
  for (let frame = 0; frame < count; frame++) {
    spectrum(pcm, (first + frame) * HOP, re, im);
    for (let j = 0; j < BANDS; j++) {
      let power = 0;
      const filter = filters[j];
      for (let k = 0; k < filter.length; k += 2) power += re[filter[k]] * filter[k + 1];
      log[frame * BANDS + j] = power;
      scale = Math.max(scale, power);
    }
  }
  for (let i = 0; i < log.length; i++) log[i] = Math.log(Math.max(1e-6, log[i] / scale));

  const x = new Float64Array(STEPS * BANDS);
  let sum = 0;
  for (let j = 0; j < BANDS; j++) {
    let col = 0;
    for (let i = 0; i < STEPS; i++) {
      const at = i * (count - 1) / (STEPS - 1), left = Math.floor(at), frac = at - left;
      const value = (1 - frac) * log[left * BANDS + j] + frac * log[Math.min(left + 1, count - 1) * BANDS + j];
      x[i * BANDS + j] = value;
      col += value;
    }
    for (let i = 0; i < STEPS; i++) {
      x[i * BANDS + j] -= .35 * col / STEPS;
      sum += x[i * BANDS + j];
    }
  }
  let variance = 0;
  for (let i = 0; i < x.length; i++) {
    x[i] -= sum / x.length;
    variance += x[i] ** 2;
  }
  const std = Math.sqrt(variance / x.length) + 1e-6;
  for (let i = 0; i < x.length; i++) x[i] = Math.fround(x[i] / std);
  return x;
}

function dense(input, offset, size, relu) {
  const out = new Float64Array(size);
  const bias = offset + input.length * size;
  for (let j = 0; j < size; j++) {
    let v = weights[bias + j];
    for (let k = 0; k < input.length; k++) v += input[k] * weights[offset++];
    out[j] = relu ? Math.max(0, v) : v;
  }
  return out;
}

/** Float32Array of normalized mono 16 kHz samples. Only accepted results clear the pilot gate. */
export function recognize(pcm16k) {
  const x = features(pcm16k);
  if (!x) return null;
  const logits = dense(dense(x, 0, 24, true), 24 * (x.length + 1), 7, false);
  const best = Math.max(...logits);
  if (!Number.isFinite(best)) return null;
  const confidence = 1 / logits.reduce((sum, score) => sum + Math.exp(score - best), 0);
  return {digit: logits.indexOf(best) + 1, confidence, accepted: confidence >= threshold};
}
