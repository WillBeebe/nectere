'use strict';

// Off-main-thread Fari audio synthesizer ('fari-synth').
// Uses only MessagePort transfers of fresh Uint16Array copies (zero SharedArrayBuffer).
// Supports Classic rapid symbols (32 kHz -> sampleRate) and Symphony chamber voices
// using preallocated voice/note pools and a single shared stereo reverb ring buffer.
class FariSynthProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.srcRate = 32000;
    this.cell = 128;
    this.outRate = (typeof sampleRate === 'number' && sampleRate > 0) ? sampleRate : 32000;
    this.ratio = this.srcRate / this.outRate;
    this.maxClassicVoices = 8;
    this.maxSymphonyVoices = 4;
    this.maxSymphonyNotes = 48; // 4 concurrent phrases * up to 11 notes + headroom

    this.alphabet = null;
    this.voices = null;
    this.sinTable = null;
    this.revL = null;
    this.revR = null;
    this.revMask = 0;
    this.revIdx = 0;
    this.revTailFrames = 0;
    this.dL1 = Math.max(1, Math.round(2083 * this.outRate / 32000));
    this.dL2 = Math.max(1, Math.round(2953 * this.outRate / 32000));
    this.dR1 = Math.max(1, Math.round(1877 * this.outRate / 32000));
    this.dR2 = Math.max(1, Math.round(3001 * this.outRate / 32000));

    this.classicPool = new Array(this.maxClassicVoices);
    for (let i = 0; i < this.maxClassicVoices; i++) {
      this.classicPool[i] = {
        active: false, tokens: null, totalSrc: 0, startFrame: 0,
        srcPos: 0, srcStep: this.ratio, gain: 1, born: 0, isSpeak: false,
      };
    }

    this.notePool = new Array(this.maxSymphonyNotes);
    for (let i = 0; i < this.maxSymphonyNotes; i++) {
      this.notePool[i] = {
        active: false, pluck: false, table: null, startFrame: 0,
        idx: 0, count: 0, invCount: 0, attack: 0, invAttack: 0,
        phase: 0, step: 0, vibPhase: 0, vibStep: 0,
        left: 0, right: 0, born: 0,
      };
    }

    this.speakQueue = [];
    this.speakHead = 0;
    this.speakEndFrame = 0;
    this.speakBar = 0;
    this.bornSeq = 0;

    this.seq = 0;
    this.tlId = 0;
    this.tlActive = false;
    this.tlStartSec = 0;
    this.tlFromMs = 0;
    this.tlPace = 1;
    this.paused = false;
    this.pauseStartedFrame = 0;
    this.muted = false;
    this.gain = 1;
    this.applyGain = false;
    this.disposed = false;
    this.wasActive = false;
    this.reportTick = 0;
    this.frameCounter = 0;

    this.port.onmessage = (event) => this._onMessage(event?.data);
  }

  _nowFrame() {
    return (typeof currentFrame === 'number' && Number.isFinite(currentFrame))
      ? currentFrame
      : this.frameCounter;
  }

  _ensureAlphabet() {
    if (this.alphabet) return;
    const hz = [
      130.813, 146.832, 164.814, 174.614, 195.998, 220, 246.942, 261.626,
      293.665, 329.628, 349.228, 391.995, 440, 493.883, 523.251, 587.330,
    ];
    const rate = 32000, cell = 128, half = rate * 500, last = cell - 1;
    const alpha = new Array(16);
    for (let s = 0; s < 16; s++) {
      const step = 4 * Math.round(hz[s] * 1000);
      const buf = new Float32Array(cell);
      for (let i = 0; i < cell; i++) {
        const phase = (i * step) % (2 * half);
        const x = phase % half;
        const wave = Math.trunc(4 * x * (half - x) / (half * half / 8192));
        const pcm = Math.trunc(wave * 4 * i * (last - i) / (last * last));
        buf[i] = (phase >= half ? -pcm : pcm) / 32768;
      }
      alpha[s] = buf;
    }
    this.alphabet = alpha;
  }

  _ensureSymphony() {
    if (this.voices) return;
    const tau = 2 * Math.PI;
    const sTab = new Float32Array(256);
    for (let i = 0; i < 256; i++) sTab[i] = Math.sin(tau * i / 256);
    this.sinTable = sTab;

    const makeWave = (partials) => {
      const out = new Float32Array(4096);
      const base = tau / 4096;
      for (let i = 0; i < 4096; i++) {
        let y = 0;
        const theta = base * i;
        for (let h = 0; h < partials.length; h++) y += partials[h] * Math.sin(theta * (h + 1));
        out[i] = y;
      }
      return out;
    };
    this.voices = {
      strings: makeWave([.76, .27, .17, .09, .045, .04, .026, .017]),
      cello: makeWave([.72, .38, .14, .12, .06, .025]),
      flute: makeWave([.93, .08, .035]),
      horn: makeWave([.86, .29, .11, .025]),
      harp: makeWave([.89, .19, .09, .045]),
    };

    const maxDelay = Math.max(this.dL1, this.dL2, this.dR1, this.dR2) + 1;
    let size = 1;
    while (size < maxDelay) size <<= 1;
    this.revL = new Float32Array(size);
    this.revR = new Float32Array(size);
    this.revMask = size - 1;
    this.revIdx = 0;
    this.revTailFrames = 0;
  }

  _clearAll(seq) {
    for (let i = 0; i < this.classicPool.length; i++) {
      const v = this.classicPool[i];
      v.active = false;
      v.tokens = null;
      v.isSpeak = false;
    }
    for (let i = 0; i < this.notePool.length; i++) {
      const n = this.notePool[i];
      n.active = false;
      n.table = null;
    }
    for (let i = this.speakHead; i < this.speakQueue.length; i++) {
      if (this.speakQueue[i]) this.speakQueue[i].tokens = null;
    }
    this.speakQueue.length = 0;
    this.speakHead = 0;
    this.speakEndFrame = 0;
    this.speakBar = 0;
    if (this.revL) {
      this.revL.fill(0);
      this.revR.fill(0);
    }
    this.revIdx = 0;
    this.revTailFrames = 0;
    this.tlId = 0;
    this.tlActive = false;
    this.paused = false;
    if (typeof seq === 'number') this.seq = seq;
    this.wasActive = false;
  }

  _allocClassicSlot(isSpeak) {
    let oldest = this.classicPool[0];
    for (let i = 0; i < this.classicPool.length; i++) {
      const v = this.classicPool[i];
      if (!v.active) return v;
      if (isSpeak && !v.isSpeak) continue;
      if (v.born < oldest.born) oldest = v;
    }
    return oldest;
  }

  _allocNoteSlot() {
    let oldest = this.notePool[0];
    for (let i = 0; i < this.notePool.length; i++) {
      const n = this.notePool[i];
      if (!n.active) return n;
      if (n.born < oldest.born) oldest = n;
    }
    return oldest;
  }

  _spawnClassic(tokens, startFrame, srcPos, pace, gain, isSpeak) {
    if (!tokens || !tokens.length) return;
    const totalSrc = tokens.length * 256;
    if (srcPos >= totalSrc) return;
    this._ensureAlphabet();
    const slot = this._allocClassicSlot(isSpeak);
    slot.active = true;
    slot.tokens = tokens;
    slot.totalSrc = totalSrc;
    slot.startFrame = startFrame;
    slot.srcPos = srcPos < 0 ? 0 : srcPos;
    slot.srcStep = this.ratio * pace;
    slot.gain = gain;
    slot.born = ++this.bornSeq;
    slot.isSpeak = isSpeak;
  }

  _spawnNote(phraseStartFrame, offsetSec, atSec, midi, instrument, gain, pan, lengthSec, detune) {
    const outRate = this.outRate;
    const count = Math.floor(lengthSec * outRate);
    if (count <= 0) return;
    const relStartSec = atSec - offsetSec;
    let startFrame = phraseStartFrame;
    let idx = 0;
    if (relStartSec >= 0) {
      startFrame += Math.round(relStartSec * outRate);
    } else {
      idx = Math.round(-relStartSec * outRate);
      if (idx >= count) return;
    }
    const pluck = instrument === 'harp';
    const step = 4096 * 440 / outRate * Math.pow(2, (midi - 69 + detune) / 12);
    const attack = outRate * (pluck ? .006 : instrument === 'strings' ? .17 : .07);
    const vibStep = (4.55 + (midi % 5) * .13) * 256 / outRate;
    let vibPhase = (pan * (256 / (2 * Math.PI))) % 256;
    if (vibPhase < 0) vibPhase += 256;

    const slot = this._allocNoteSlot();
    slot.active = true;
    slot.pluck = pluck;
    slot.table = this.voices[instrument];
    slot.startFrame = startFrame;
    slot.idx = idx;
    slot.count = count;
    slot.invCount = 1 / count;
    slot.attack = attack;
    slot.invAttack = attack > 0 ? 1 / attack : 1;
    slot.phase = idx * step;
    slot.step = step;
    slot.vibPhase = vibPhase + idx * vibStep;
    slot.vibStep = vibStep;
    slot.left = gain * Math.sqrt((1 - pan) * 0.5);
    slot.right = gain * Math.sqrt((1 + pan) * 0.5);
    slot.born = ++this.bornSeq;
  }

  _spawnSymphonyPhrase(tokens, startFrame, offsetSec, seconds, bar, role, gainScale) {
    if (seconds <= 0) return;
    if (offsetSec >= seconds + 1.25) return;
    this._ensureSymphony();
    const harmony = [
      [38, 57, 62, 64, 66, 69, 74],
      [35, 54, 59, 62, 66, 69, 71],
      [31, 55, 59, 62, 66, 69, 74],
      [33, 52, 57, 61, 64, 69, 71],
    ];
    const chord = harmony[((Math.floor(bar / 2) % 4) + 4) % 4];
    const sustain = seconds + .92;
    const level = Math.min(1, Math.sqrt(seconds / .48)) * gainScale;
    this._spawnNote(startFrame, offsetSec, 0, chord[0], 'cello', .15 * level, -.16, sustain, 0);
    this._spawnNote(startFrame, offsetSec, .012, chord[1], 'strings', .095 * level, -.64, sustain, -.047);
    this._spawnNote(startFrame, offsetSec, .028, chord[2], 'strings', .091 * level, .59, sustain, .034);
    this._spawnNote(startFrame, offsetSec, .039, chord[4], 'strings', .065 * level, -.28, sustain, -.025);
    this._spawnNote(startFrame, offsetSec, .019, chord[1], 'strings', .066 * level, .38, sustain, .05);

    const steps = Math.min(4, Math.max(1, Math.round(seconds / .128)));
    const solo = role === 'ada' ? 'flute' : role === 'gateway' ? 'horn'
      : role === 'reader' ? 'strings' : role === 'calculator' ? 'harp' : (bar & 1) ? 'flute' : 'horn';
    const symLen = tokens ? tokens.length : 0;
    for (let i = 0; i < steps; i++) {
      const sStart = Math.floor(i * symLen / steps);
      const sEnd = Math.floor((i + 1) * symLen / steps);
      let hash = 2166136261;
      for (let j = sStart; j < sEnd; j++) hash = Math.imul(hash ^ tokens[j], 16777619);
      const degree = ((hash >>> 0) + i + bar) % 5;
      const at = i * seconds / steps;
      const high = chord[degree + 1] + 12;
      this._spawnNote(startFrame, offsetSec, at, high, 'harp', .116 * level * ((i & 1) ? .7 : 1), -.5 + i * .21, .81, 0);
      if (!i || (i === 2 && steps >= 3)) {
        const pitch = chord[degree + 1] + (solo === 'flute' ? 12 : 0);
        this._spawnNote(startFrame, offsetSec, at, pitch, solo, .126 * level, solo === 'flute' ? .4 : -.24, .66, 0);
      }
    }
  }

  _hasActiveClassicSpeak() {
    for (let i = 0; i < this.classicPool.length; i++) {
      if (this.classicPool[i].active && this.classicPool[i].isSpeak) return true;
    }
    return false;
  }

  _pumpSpeak(nowFrame) {
    if (this.paused || this.muted || this.speakHead >= this.speakQueue.length) return;
    const lookaheadFrames = Math.ceil(0.06 * this.outRate);
    while (this.speakHead < this.speakQueue.length) {
      const msg = this.speakQueue[this.speakHead];
      if (!msg || !msg.tokens || msg.offset >= msg.tokens.length) {
        if (msg) msg.tokens = null;
        this.speakQueue[this.speakHead] = undefined;
        this.speakHead++;
        continue;
      }
      if (msg.mode === 'symphony') {
        if (this.speakEndFrame > nowFrame + lookaheadFrames) break;
        const n = Math.min(msg.tokens.length - msg.offset, Math.max(1, Math.round(512 / msg.ms)));
        const sub = msg.tokens.subarray(msg.offset, msg.offset + n);
        const durSec = (n * msg.ms) / 1000;
        const startFrame = Math.max(this.speakEndFrame, nowFrame);
        this._spawnSymphonyPhrase(sub, startFrame, 0, durSec, this.speakBar++, msg.role, 1);
        this.speakEndFrame = startFrame + Math.max(1, Math.round(durSec * this.outRate));
        msg.offset += n;
        if (msg.offset >= msg.tokens.length) {
          msg.tokens = null;
          this.speakQueue[this.speakHead] = undefined;
          this.speakHead++;
        }
      } else {
        if (this._hasActiveClassicSpeak()) break;
        const startFrame = Math.max(this.speakEndFrame, nowFrame);
        const tokens = msg.tokens;
        const durFrames = Math.ceil((tokens.length * 256) / (this.ratio * msg.pace));
        this._spawnClassic(tokens, startFrame, 0, msg.pace, 1, true);
        this.speakEndFrame = startFrame + Math.max(1, durFrames);
        msg.tokens = null;
        this.speakQueue[this.speakHead] = undefined;
        this.speakHead++;
        break;
      }
    }
    if (this.speakHead >= this.speakQueue.length) {
      this.speakQueue.length = 0;
      this.speakHead = 0;
    } else if (this.speakHead >= 64 && this.speakHead * 2 >= this.speakQueue.length) {
      this.speakQueue.splice(0, this.speakHead);
      this.speakHead = 0;
    }
  }

  _onMessage(msg) {
    if (!msg || typeof msg !== 'object') return;
    const nowFrame = this._nowFrame();
    switch (msg.type) {
      case 'stop':
        this._clearAll(msg.seq);
        this.port.postMessage({ type: 'state', seq: this.seq, queuedMs: 0, active: false, tlId: 0, positionMs: 0 });
        return;
      case 'dispose':
        this._clearAll(msg.seq);
        this.disposed = true;
        return;
      case 'pause':
        if (!this.paused) {
          this.paused = true;
          this.pauseStartedFrame = nowFrame;
        }
        return;
      case 'resume':
        if (this.paused) {
          const delta = nowFrame - this.pauseStartedFrame;
          this.paused = false;
          if (delta > 0) {
            this.speakEndFrame += delta;
            if (this.tlActive) this.tlStartSec += delta / this.outRate;
            for (let i = 0; i < this.classicPool.length; i++) {
              if (this.classicPool[i].active) this.classicPool[i].startFrame += delta;
            }
            for (let i = 0; i < this.notePool.length; i++) {
              if (this.notePool[i].active) this.notePool[i].startFrame += delta;
            }
          }
        }
        return;
      case 'volume':
        if (Number.isFinite(msg.gain)) {
          const clamped = Math.max(0, Math.min(1, msg.gain));
          this.muted = clamped <= 0;
          this.applyGain = Boolean(msg.applyGain);
          this.gain = clamped;
          if (this.muted) this._clearAll(this.seq);
        }
        return;
      case 'speak': {
        if (typeof msg.seq === 'number') this.seq = msg.seq;
        if (this.muted || !(msg.tokens instanceof Uint16Array) || !msg.tokens.length) return;
        this.speakQueue.push({
          mode: msg.mode === 'symphony' ? 'symphony' : 'classic',
          tokens: msg.tokens,
          offset: 0,
          pace: Number.isFinite(msg.pace) && msg.pace > 0 ? msg.pace : 1,
          ms: Number.isFinite(msg.ms) && msg.ms > 0 ? msg.ms : 8,
          role: String(msg.role || ''),
        });
        this._pumpSpeak(nowFrame);
        return;
      }
      case 'timelineStart':
        if (typeof msg.seq === 'number') this.seq = msg.seq;
        this.tlId = msg.tlId || 0;
        this.tlActive = true;
        this.tlStartSec = Number.isFinite(msg.startSec) ? msg.startSec : nowFrame / this.outRate;
        this.tlFromMs = Number.isFinite(msg.fromMs) ? msg.fromMs : 0;
        this.tlPace = Number.isFinite(msg.pace) && msg.pace > 0 ? msg.pace : 1;
        return;
      case 'timelineBatch': {
        if (!this.tlActive || msg.tlId !== this.tlId || !Array.isArray(msg.items) || this.muted) return;
        const isSym = msg.mode === 'symphony';
        const cap = isSym ? this.maxSymphonyVoices : this.maxClassicVoices;
        const count = Math.min(msg.items.length, cap);
        const pace = Number.isFinite(msg.pace) && msg.pace > 0 ? msg.pace : 1;
        const gain = isSym ? (count > 1 ? 1 / Math.sqrt(count) : 1) : (count > 4 ? 1 / Math.sqrt(count) : 1);
        for (let i = 0; i < count; i++) {
          const item = msg.items[i];
          if (!item || !(item.tokens instanceof Uint16Array) || !item.tokens.length) continue;
          let startFrame = Math.round((Number.isFinite(item.startSec) ? item.startSec : nowFrame / this.outRate) * this.outRate);
          let lateSec = 0;
          if (startFrame < nowFrame) {
            lateSec = (nowFrame - startFrame) / this.outRate;
            startFrame = nowFrame;
          }
          const baseOff = Number.isFinite(item.offsetSec) && item.offsetSec > 0 ? item.offsetSec : 0;
          if (isSym) {
            this._spawnSymphonyPhrase(item.tokens, startFrame, baseOff + lateSec, (item.ms || 0) / 1000, item.bar || 0, item.role || '', gain);
          } else {
            this._spawnClassic(item.tokens, startFrame, (baseOff + lateSec * pace) * this.srcRate, pace, gain, false);
          }
        }
        return;
      }
      default:
        return;
    }
  }

  _queuedSpeakMs(nowFrame) {
    let rem = this.speakEndFrame > nowFrame ? (this.speakEndFrame - nowFrame) * 1000 / this.outRate : 0;
    for (let i = this.speakHead; i < this.speakQueue.length; i++) {
      const m = this.speakQueue[i];
      if (m && m.tokens) rem += (m.tokens.length - m.offset) * m.ms;
    }
    return rem;
  }

  process(_inputs, outputs) {
    if (this.disposed) return false;
    const out = outputs[0];
    if (!out || !out.length) return true;
    const outL = out[0];
    const outR = out[1] || outL;
    const frames = outL.length;
    const nowFrame = this._nowFrame();

    if (this.paused || this.muted) {
      outL.fill(0);
      if (outR !== outL) outR.fill(0);
      this.frameCounter += frames;
      return true;
    }

    outL.fill(0);
    if (outR !== outL) outR.fill(0);
    this._pumpSpeak(nowFrame);

    let symWrote = false;
    let anyActive = this.speakHead < this.speakQueue.length;

    // 1. Render active Symphony sub-note oscillators at native sampleRate.
    const sTab = this.sinTable;
    for (let v = 0; v < this.notePool.length; v++) {
      const n = this.notePool[v];
      if (!n.active) continue;
      anyActive = true;
      const offset = n.startFrame - nowFrame;
      if (offset >= frames) continue;
      let i = offset > 0 ? offset : 0;
      const table = n.table;
      const count = n.count;
      const invCount = n.invCount;
      const attack = n.attack;
      const invAttack = n.invAttack;
      const step = n.step;
      const left = n.left;
      const right = n.right;
      let idx = n.idx;
      let phase = n.phase;
      if (n.pluck) {
        for (; i < frames && idx < count; i++, idx++) {
          const a = idx < attack ? idx * invAttack : 1;
          const om = 1 - idx * invCount;
          const om2 = om * om;
          const y = table[phase & 4095] * a * om2 * om2;
          phase += step;
          outL[i] += left * y;
          if (outR !== outL) outR[i] += right * y;
        }
      } else {
        let vibPhase = n.vibPhase;
        const vibStep = n.vibStep;
        for (; i < frames && idx < count; i++, idx++) {
          const t = idx * invCount;
          const a = idx < attack ? idx * invAttack : 1;
          const om2 = 1 - t * t;
          const y = table[phase & 4095] * a * a * (3 - 2 * a) * om2 * om2;
          phase += step * (1 + .0026 * a * sTab[vibPhase & 255]);
          vibPhase += vibStep;
          outL[i] += left * y;
          if (outR !== outL) outR[i] += right * y;
        }
        n.vibPhase = vibPhase;
      }
      n.idx = idx;
      n.phase = phase;
      symWrote = true;
      if (idx >= count) {
        n.active = false;
        n.table = null;
      }
    }

    // 2. Single shared stereo feedback reverb for Symphony (bypassed when idle).
    if (symWrote) {
      this.revTailFrames = Math.ceil(1.25 * this.outRate);
    }
    if (this.revTailFrames > 0 && this.revL) {
      const revL = this.revL, revR = this.revR, mask = this.revMask;
      const dL1 = this.dL1, dL2 = this.dL2, dR1 = this.dR1, dR2 = this.dR2;
      let ri = this.revIdx;
      for (let i = 0; i < frames; i++) {
        let wl = outL[i] + .14 * revR[(ri - dL1) & mask] + .085 * revL[(ri - dL2) & mask];
        let wr = outR[i] + .12 * revL[(ri - dR1) & mask] + .091 * revR[(ri - dR2) & mask];
        if (wl > -1e-12 && wl < 1e-12) wl = 0;
        if (wr > -1e-12 && wr < 1e-12) wr = 0;
        revL[ri] = wl;
        revR[ri] = wr;
        outL[i] = wl;
        if (outR !== outL) outR[i] = wr;
        ri = (ri + 1) & mask;
      }
      this.revIdx = ri;
      if (!symWrote) {
        this.revTailFrames = Math.max(0, this.revTailFrames - frames);
      }
      anyActive = true;
    }

    // 3. Render active Classic rapid-symbol voices with 32 kHz -> sampleRate conversion.
    const alpha = this.alphabet;
    for (let v = 0; v < this.classicPool.length; v++) {
      const c = this.classicPool[v];
      if (!c.active) continue;
      anyActive = true;
      const offset = c.startFrame - nowFrame;
      if (offset >= frames) continue;
      let i = offset > 0 ? offset : 0;
      const tokens = c.tokens;
      const totalSrc = c.totalSrc;
      const srcStep = c.srcStep;
      const gain = c.gain;
      let srcPos = c.srcPos;
      for (; i < frames && srcPos < totalSrc; i++, srcPos += srcStep) {
        const tokIdx = (srcPos >>> 8);
        const sub = srcPos - (tokIdx << 8);
        const t = tokens[tokIdx];
        let wL, wR, local;
        if (sub < 128) {
          wL = alpha[t >>> 12];
          wR = alpha[(t >>> 8) & 15];
          local = sub;
        } else {
          wL = alpha[(t >>> 4) & 15];
          wR = alpha[t & 15];
          local = sub - 128;
        }
        const i0 = local | 0;
        const frac = local - i0;
        const sL = i0 < 127 ? wL[i0] + (wL[i0 + 1] - wL[i0]) * frac : wL[127];
        const sR = i0 < 127 ? wR[i0] + (wR[i0 + 1] - wR[i0]) * frac : wR[127];
        outL[i] += sL * gain;
        if (outR !== outL) outR[i] += sR * gain;
      }
      c.srcPos = srcPos;
      if (srcPos >= totalSrc) {
        c.active = false;
        c.tokens = null;
        c.isSpeak = false;
      }
    }

    if (this.applyGain && this.gain !== 1) {
      const g = this.gain;
      for (let i = 0; i < frames; i++) {
        outL[i] *= g;
        if (outR !== outL) outR[i] *= g;
      }
    }

    const nextFrame = nowFrame + frames;
    if (this.speakHead < this.speakQueue.length && !this._hasActiveClassicSpeak()) {
      this._pumpSpeak(nextFrame);
    }

    this.frameCounter += frames;
    if (anyActive || this.wasActive) {
      this.reportTick += 1;
      if (!anyActive || (this.reportTick & 15) === 0) {
        const queuedMs = this._queuedSpeakMs(nextFrame);
        const nowSec = nextFrame / this.outRate;
        const positionMs = this.tlActive
          ? this.tlFromMs + Math.max(0, nowSec - this.tlStartSec) * 1000 * this.tlPace
          : 0;
        this.port.postMessage({
          type: 'state',
          seq: this.seq,
          queuedMs,
          active: anyActive,
          tlId: this.tlId,
          positionMs,
        });
      }
      this.wasActive = anyActive;
    }
    return true;
  }
}

registerProcessor('fari-synth', FariSynthProcessor);
