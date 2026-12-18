(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const defaultPhrase = N.symphony?.phrase || null;

  // The board records a public verb, never the rest of a coordination packet.
  // These first-token values are checked against coordination.Lookup in Go.
  const opCodes = Object.freeze({
    task_dispatch: 6, task_cancel: 9, work_report: 13, witness_review: 14,
    board_post: 67, task_create: 69, task_claim: 70, task_resolve: 71, task_mutate: 72,
    accord_open: 76, accord_propose: 77, accord_vote: 78, accord_resolve: 79, blackboard_put: 82,
  });

  // Concert pitches for Fari <00> through <15>, matching the source player.
  const hz = [130.813, 146.832, 164.814, 174.614, 195.998, 220, 246.942, 261.626,
    293.665, 329.628, 349.228, 391.995, 440, 493.883, 523.251, 587.330];
  const motifs = {
    running: [1, 5], completed: [5, 8, 12], failed: [10, 9, 1], blocked: [9, 10],
    waiting: [5, 5], skipped: [3], cancelled: [8, 1], fari: [11, 14],
  };
  const rate = 32000, beat = rate * 0.09, decay = rate * 0.2;
  const MAX_SYMPHONY_VOICES = 4;
  const MAX_CLASSIC_VOICES = 8;
  const MAX_MIX_SAMPLES = rate * 4;
  const MAX_CLIPS_CLASSIC = 16;
  const MAX_CLIPS_SYMPHONY = 4;

  const clips = new Map(), playing = new Map();
  let context = null, master = null, compressor = null, volume = 0.5;
  let workletNode = null, workletPromise = null, workletFailed = false;
  let workletSeq = 0, timelineSeq = 0, workletUntil = 0, workletActive = false;
  let mode = 'classic', bar = 0, spokenOnly = false;

  const isHidden = () => Boolean(root.document?.hidden || N.api?.isHostOccluded?.());
  const ready = () => context?.state === 'running' || (mode === 'spoken' && spokenOnly);

  function getBus() {
    if (!context || !master) return null;
    if (compressor) return compressor;
    if (typeof context.createDynamicsCompressor === 'function') {
      const c = context.createDynamicsCompressor();
      c.threshold.value = -6;
      c.knee.value = 3;
      c.attack.value = 0.001;
      c.connect(master);
      compressor = c;
      return c;
    }
    return master;
  }

  function releaseVoice(voice) {
    if (!voice) return;
    voice.onended = null;
    try { voice.disconnect(); } catch (_) {}
    try { voice.buffer = null; } catch (_) {}
  }

  // Fari wire/notation.SoundOf. The fast alphabet is two octaves above
  // concert pitch. All integer intermediates fit exactly in a JS number.
  const cell = 128;
  function rapidSymbol(frequency) {
    const step = 4 * Math.round(frequency * 1000), half = rate * 500, last = cell - 1;
    const out = new Float32Array(cell);
    for (let i = 0; i < cell; i++) {
      const phase = (i * step) % (2 * half), x = phase % half;
      const wave = Math.trunc(4 * x * (half - x) / (half * half / 8192));
      const pcm = Math.trunc(wave * 4 * i * (last - i) / (last * last));
      out[i] = (phase >= half ? -pcm : pcm) / 32768;
    }
    return out;
  }

  // wire/score.WriteTokens spells even zeroes and repeats. Only expand a few
  // chunks ahead. A whole 65,536-token stream would take 128 MiB as floats.
  const speech = [];
  let speechHead = 0;
  const scheduled = new Set();
  let alphabet = null, until = 0, queuedMs = 0, cancelTimeline = null;

  const speechEmpty = () => speechHead >= speech.length;
  const speechPeek = () => speech[speechHead];
  function speechPop() {
    const item = speech[speechHead];
    speech[speechHead] = undefined;
    speechHead += 1;
    if (speechHead >= speech.length) {
      speech.length = 0;
      speechHead = 0;
    } else if (speechHead >= 64 && speechHead * 2 >= speech.length) {
      speech.splice(0, speechHead);
      speechHead = 0;
    }
    return item;
  }

  const speed = n => Number.isFinite(n) ? Math.min(4, Math.max(0.25, n)) : 1;
  // Short orchestral gestures need an audible attack, even for a one-token reply.
  const tokenMs = (n = 1, length = 0) => (mode === 'symphony' && length
    ? Math.max(8, 240 / length) : 2000 * cell / rate) / speed(n);
  const pending = () => {
    if (mode === 'spoken') return Number(N.narration.pending());
    if (!context) return 0;
    if (workletNode) return workletActive ? Math.max(0, (workletUntil - context.currentTime) * 1000) : 0;
    return queuedMs + Math.max(0, until - context.currentTime) * 1000;
  };

  function orchestrate() {
    // Only render a short bounded lookahead so phrases ring smoothly without
    // accumulating unbounded nodes or changing pitch at higher playback speeds.
    const bus = getBus();
    if (!bus) return;
    while (!speechEmpty() && scheduled.size < 6 && until < context.currentTime + 0.9) {
      const msg = speechPeek();
      const n = Math.min(msg.tokens.length - msg.offset, Math.max(1, Math.round(512 / msg.ms)));
      const symbols = msg.tokens.subarray(msg.offset, msg.offset + n);
      const ms = n * msg.ms;
      const voice = context.createBufferSource();
      voice.buffer = N.symphony.phrase(context, symbols, ms / 1000, bar++, msg.role);
      msg.offset += n;
      if (msg.offset === msg.tokens.length) speechPop();
      voice.connect(bus);
      scheduled.add(voice);
      voice.onended = () => {
        scheduled.delete(voice);
        releaseVoice(voice);
        refill();
      };
      const start = Math.max(until, context.currentTime);
      voice.start(start);
      until = start + ms / 1000;
      queuedMs = !speechEmpty() ? Math.max(0, queuedMs - ms) : 0;
    }
  }

  function classicClip(symbols, mix, sample = 0, gain = 1) {
    alphabet ||= hz.map(rapidSymbol);
    const len = symbols.length;
    const clip = mix || context.createBuffer(2, 2 * cell * len, rate);
    const left = clip.getChannelData(0), right = clip.getChannelData(1);
    const maxLen = left.length;
    if (!mix) {
      if (gain === 1) {
        for (let i = 0; i < len; i++) {
          const t = symbols[i], j = sample + (i << 8);
          left.set(alphabet[t >>> 12], j);
          right.set(alphabet[(t >>> 8) & 15], j);
          left.set(alphabet[(t >>> 4) & 15], j + 128);
          right.set(alphabet[t & 15], j + 128);
        }
      } else {
        for (let i = 0; i < len; i++) {
          const t = symbols[i], j = sample + (i << 8);
          const l0 = alphabet[t >>> 12], r0 = alphabet[(t >>> 8) & 15];
          const l1 = alphabet[(t >>> 4) & 15], r1 = alphabet[t & 15];
          for (let k = 0; k < 128; k++) {
            left[j + k] = l0[k] * gain;
            right[j + k] = r0[k] * gain;
            left[j + 128 + k] = l1[k] * gain;
            right[j + 128 + k] = r1[k] * gain;
          }
        }
      }
      return clip;
    }
    if (gain === 1) {
      for (let i = 0; i < len; i++) {
        const t = symbols[i], j = sample + (i << 8);
        if (j + 256 > maxLen) break;
        const l0 = alphabet[t >>> 12], r0 = alphabet[(t >>> 8) & 15];
        const l1 = alphabet[(t >>> 4) & 15], r1 = alphabet[t & 15];
        for (let k = 0; k < 128; k++) {
          left[j + k] += l0[k];
          right[j + k] += r0[k];
          left[j + 128 + k] += l1[k];
          right[j + 128 + k] += r1[k];
        }
      }
    } else {
      for (let i = 0; i < len; i++) {
        const t = symbols[i], j = sample + (i << 8);
        if (j + 256 > maxLen) break;
        const l0 = alphabet[t >>> 12], r0 = alphabet[(t >>> 8) & 15];
        const l1 = alphabet[(t >>> 4) & 15], r1 = alphabet[t & 15];
        for (let k = 0; k < 128; k++) {
          left[j + k] += l0[k] * gain;
          right[j + k] += r0[k] * gain;
          left[j + 128 + k] += l1[k] * gain;
          right[j + 128 + k] += r1[k] * gain;
        }
      }
    }
    return clip;
  }

  function refill() {
    if (isHidden()) return stop();
    if (!context || context.state !== 'running') return;
    if (mode === 'symphony') return orchestrate();
    const bus = getBus();
    if (!bus) return;
    while (!speechEmpty() && scheduled.size < 3) {
      const pace = speechPeek().pace;
      const batch = new Uint16Array(64);
      let n = 0;
      while (n < batch.length && !speechEmpty() && speechPeek().pace === pace) {
        const msg = speechPeek();
        const take = Math.min(batch.length - n, msg.tokens.length - msg.offset);
        batch.set(msg.tokens.subarray(msg.offset, msg.offset + take), n);
        n += take;
        msg.offset += take;
        if (msg.offset === msg.tokens.length) speechPop();
      }
      const voice = context.createBufferSource();
      voice.buffer = classicClip(batch.subarray(0, n));
      voice.playbackRate.value = pace;
      voice.connect(bus);
      scheduled.add(voice);
      voice.onended = () => {
        scheduled.delete(voice);
        releaseVoice(voice);
        refill();
      };
      const start = Math.max(until, context.currentTime), ms = n * tokenMs(pace);
      voice.start(start);
      until = start + ms / 1000;
      queuedMs = !speechEmpty() ? Math.max(0, queuedMs - ms) : 0;
    }
  }

  function speak(tokens, multiplier = 1, role = '') {
    if (isHidden()) { clips.clear(); return; }
    if (!volume || context?.state !== 'running' || !tokens?.length) return;
    if (!(tokens instanceof Uint16Array)) {
      if (!Array.isArray(tokens)) return;
      for (let i = 0; i < tokens.length; i++) {
        const t = tokens[i];
        if (!Number.isInteger(t) || t < 0 || t > 65535) return;
      }
    }
    if (mode === 'spoken') return;
    // Always copy into a fresh Uint16Array so caller's f.tokens is never detached or aliased.
    const copy = new Uint16Array(tokens);
    if (workletNode) {
      const sp = speed(multiplier);
      const ms = mode === 'symphony' ? tokenMs(multiplier, copy.length) : tokenMs(multiplier);
      const durMs = copy.length * ms;
      workletUntil = Math.max(workletUntil, context.currentTime) + durMs / 1000;
      workletActive = true;
      const seq = ++workletSeq;
      try {
        workletNode.port.postMessage(
          { type: 'speak', seq, mode, tokens: copy, pace: sp, ms, role: role || '' },
          [copy.buffer],
        );
        return;
      } catch (_) {
        workletUntil = 0;
        workletActive = false;
      }
    }
    if (mode === 'symphony') {
      const ms = tokenMs(multiplier, copy.length);
      speech.push({ tokens: copy, offset: 0, ms, role });
      queuedMs += copy.length * ms;
      return refill();
    }
    speech.push({ tokens: copy, offset: 0, pace: speed(multiplier) });
    queuedMs += copy.length * tokenMs(multiplier);
    refill();
  }

  // Timed playback uses the device clock. All public offsets, including a
  // negative live pre-roll, are milliseconds in the original recording.
  // Immutable token views belong to the unlocked player until stop.
  function timeline(entries, multiplier = 1, fromMs = 0) {
    if (isHidden()) { clips.clear(); return null; }
    if (!volume || context?.state !== 'running' ||
        mode === 'spoken' || !Number.isFinite(fromMs)) return null;
    stop();
    const pace = speed(multiplier), music = mode === 'symphony';
    const start = context.currentTime + 0.03, tail = music ? 1250 * pace : 0;
    const cap = music ? MAX_SYMPHONY_VOICES : MAX_CLASSIC_VOICES;
    const tlId = ++timelineSeq;
    const tlSeq = ++workletSeq;
    let stoppedAt;
    const position = () => stoppedAt ?? fromMs + Math.max(0, context.currentTime - start) * 1000 * pace;
    const queue = [];
    let head = 0, active = [], nextBar = 0, duration = 0, timer, workletStartedNode = null;

    function ensureTimelineWorklet() {
      if (!workletNode || workletStartedNode === workletNode) return;
      workletNode.port.postMessage({ type: 'timelineStart', seq: tlSeq, tlId, startSec: start, fromMs, pace });
      workletStartedNode = workletNode;
    }

    if (workletNode) {
      try { ensureTimelineWorklet(); } catch (_) {}
    }

    function cancel() {
      stoppedAt = position();
      root.clearTimeout(timer);
      queue.length = 0;
      head = 0;
      active.length = 0;
      cancelTimeline = null;
    }
    cancelTimeline = cancel;

    // Mix a short window of starts into a single source (or transfer fresh
    // token copies to the AudioWorklet). Voices are capped per 125ms window
    // so dense concurrent bursts cannot stall the main thread.
    function schedule(batch, now) {
      const n = Math.min(batch.length, cap);
      if (n <= 0) return;

      if (workletNode) {
        const wireItems = new Array(n);
        const transfers = new Array(n);
        for (let i = 0; i < n; i++) {
          const b = batch[i];
          const at = Math.max(b.at, now);
          const copy = new Uint16Array(b.tokens);
          transfers[i] = copy.buffer;
          wireItems[i] = {
            tokens: copy,
            startSec: start + (at - fromMs) / (1000 * pace),
            offsetSec: (at - b.at) / (1000 * (music ? pace : 1)),
            ms: b.ms / pace,
            bar: b.bar,
            role: b.role || '',
          };
        }
        try {
          ensureTimelineWorklet();
          workletNode.port.postMessage(
            { type: 'timelineBatch', seq: tlSeq, tlId, mode, pace, items: wireItems },
            transfers,
          );
          return;
        } catch (_) {}
      }

      const bus = getBus();
      if (!bus || scheduled.size >= 32) return;
      let first = Infinity;
      for (let i = 0; i < n; i++) {
        if (batch[i].at < first) first = batch[i].at;
      }
      const scale = music ? pace : 1;
      let length = 0;
      for (let i = 0; i < n; i++) {
        const b = batch[i];
        b.sample = Math.round((b.at - first) * rate / (1000 * scale));
        const count = music ? Math.ceil(rate * (b.ms / (1000 * pace) + 1.25)) : b.tokens.length * 2 * cell;
        const end = b.sample + count;
        if (end > length) length = end;
      }
      if (length <= 0) return;
      if (length > MAX_MIX_SAMPLES) length = MAX_MIX_SAMPLES;

      const mix = context.createBuffer(2, length, rate);
      if (!music) {
        // Keep classic PCM untouched at normal concurrency (<=4 voices * 0.25 peak <= 1.0)
        // to preserve exact wire/score samples; scale heavier bursts by 1/sqrt(n).
        const gain = n > 4 ? 1 / Math.sqrt(n) : 1;
        for (let i = 0; i < n; i++) {
          const b = batch[i];
          if (b.sample >= 0 && b.sample < length) classicClip(b.tokens, mix, b.sample, gain);
        }
      } else {
        const gain = n > 1 ? 1 / Math.sqrt(n) : 1;
        const sym = N.symphony;
        const useDirect = typeof sym?.phraseInto === 'function' && (!defaultPhrase || sym.phrase === defaultPhrase);
        const outL = mix.getChannelData(0), outR = mix.getChannelData(1);
        if (useDirect) {
          for (let i = 0; i < n; i++) {
            const b = batch[i];
            if (b.sample >= 0 && b.sample < length) {
              sym.phraseInto(outL, outR, b.sample, b.tokens, b.ms / (1000 * pace), b.bar, b.role, undefined, true, gain);
            }
          }
          if (typeof sym.reverb === 'function') sym.reverb(outL, outR, 0, length);
        } else {
          for (let i = 0; i < n; i++) {
            const b = batch[i];
            if (b.sample < 0 || b.sample >= length) continue;
            const clip = sym.phrase(context, b.tokens, b.ms / (1000 * pace), b.bar, b.role);
            const inL = clip.getChannelData(0), inR = clip.getChannelData(1);
            const avail = Math.min(inL.length, length - b.sample);
            for (let k = 0; k < avail; k++) {
              outL[b.sample + k] += inL[k] * gain;
              outR[b.sample + k] += inR[k] * gain;
            }
          }
        }
      }

      const voice = context.createBufferSource();
      voice.buffer = mix;
      voice.playbackRate.value = music ? 1 : pace;
      voice.connect(bus);
      scheduled.add(voice);
      voice.onended = () => {
        scheduled.delete(voice);
        releaseVoice(voice);
      };
      const at = Math.max(first, now);
      const maxOffset = Math.max(0, (length - 1) / rate);
      const startOffset = Math.min(maxOffset, Math.max(0, (at - first) / (1000 * scale)));
      voice.start(start + (at - fromMs) / (1000 * pace), startOffset);
    }

    function pump() {
      if (cancelTimeline !== cancel) return;
      if (isHidden()) return stop();
      const now = position(), through = now + 125 * pace, batch = [];
      while (head < queue.length && queue[head].at <= through) {
        const item = queue[head++];
        // Skip entries whose entire duration + reverb tail already expired.
        if (item.at + item.tokens.length * item.ms + tail > now) active.push(item);
      }
      if (head >= queue.length) {
        head = queue.length = 0;
      } else if (head >= 256 && head * 2 >= queue.length) {
        queue.splice(0, head);
        head = 0;
      }
      let next = queue[head]?.at ?? Infinity;
      let keep = 0;
      for (let i = 0; i < active.length; i++) {
        const msg = active[i];
        const { at, tokens, role, width, ms } = msg;
        // Retain the original bar number when seeking. Ignore expired blocks
        // after a late timer so the mix window stays bounded.
        const blockMs = width * ms;
        if (now - at - tail >= blockMs) {
          const skip = Math.floor((now - at - tail) / blockMs);
          msg.offset = Math.max(msg.offset, skip * width);
        }
        let stillActive = false;
        while (msg.offset < tokens.length) {
          const when = at + msg.offset * ms;
          if (when > through) {
            if (when < next) next = when;
            stillActive = true;
            break;
          }
          const part = tokens.subarray(msg.offset, msg.offset + width);
          if (when + ms * part.length + tail > now && batch.length < cap) {
            batch.push({ at: when, tokens: part, ms: ms * part.length, bar: msg.bar + msg.offset / width, role });
          }
          msg.offset += part.length;
        }
        if (stillActive) active[keep++] = msg;
      }
      active.length = keep;
      if (batch.length) schedule(batch, now);
      if (Number.isFinite(next)) {
        timer = root.setTimeout(pump, Math.max(10, Math.min(30000, (next - position()) / pace - 95)));
      }
    }

    function append(list) {
      if (cancelTimeline !== cancel) return;
      let reorder = false;
      for (let i = 0; i < list.length; i++) {
        const entry = list[i];
        const { at, tokens, role } = entry;
        if (!Number.isFinite(at) || at < 0) continue;
        // A silent delivery still extends the recording, without a timer
        // or a bar of its own.
        if (tokens == null || !tokens.length) {
          duration = Math.max(duration, at);
          continue;
        }
        if (!(tokens instanceof Uint16Array)) continue;
        const ms = tokenMs(1, tokens.length);
        duration = Math.max(duration, at + tokens.length * ms);
        const width = music ? Math.max(1, Math.round(512 * pace / ms)) : 64;
        if (at + tokens.length * ms + tail > fromMs) {
          if (queue.length > head && at < queue[queue.length - 1].at) reorder = true;
          queue.push({ at, tokens, role, ms, width, bar: nextBar, offset: 0 });
        }
        nextBar += Math.ceil(tokens.length / width);
      }
      // An earlier observation from a different gateway can arrive later.
      // Keep already scheduled starts intact and ties in arrival order.
      if (reorder) {
        queue.splice(0, head);
        head = 0;
        queue.sort((a, b) => a.at - b.at);
      }
      root.clearTimeout(timer);
      pump();
    }
    append(entries || []);
    return { position, append, duration: () => duration };
  }

  function pluck(channel, start, symbol, level) {
    const step = 2 * Math.PI * hz[symbol] / rate;
    const invDecay = 1 / decay;
    for (let i = 0; i < decay; i++) {
      const t = i * invDecay, phase = step * i;
      const om = 1 - t;
      const a = i < 160 ? i / 160 : 1;
      const envelope = a * om * om * om;
      channel[start + i] += level * envelope * (Math.sin(phase) + 0.18 * om * Math.sin(2 * phase));
    }
  }

  function render(kind, token, pan) {
    const notes = motifs[kind];
    const clip = context.createBuffer(2, beat * (notes.length - 1) + decay, rate);
    const left = clip.getChannelData(0), right = clip.getChannelData(1);
    if (token) {
      // Slow down the two stereo cells of a Fari uint16. High byte first,
      // high nibble on the left. Leading zeroes sound C3 in both channels.
      const bytes = [token >> 8, token & 255];
      for (let i = 0; i < 2; i++) {
        const b = bytes[i];
        pluck(left, i * beat, b >> 4, 0.13);
        pluck(right, i * beat, b & 15, 0.13);
      }
    } else {
      for (let i = 0; i < notes.length; i++) {
        const symbol = notes[i];
        pluck(left, i * beat, symbol, 0.13 - pan * 0.035);
        pluck(right, i * beat, symbol, 0.13 + pan * 0.035);
      }
    }
    return clip;
  }

  async function ensureWorklet(current) {
    if (workletNode || workletFailed) return;
    if (typeof current.audioWorklet?.addModule !== 'function' || typeof root.AudioWorkletNode !== 'function') return;
    if (workletPromise) {
      await workletPromise;
      return;
    }
    const loader = (async () => {
      try {
        await current.audioWorklet.addModule('/fari-audio-worklet.js');
        if (current !== context || current.state !== 'running') return;
        const bus = getBus();
        if (!bus) return;
        const node = new root.AudioWorkletNode(current, 'fari-synth', {
          numberOfInputs: 0,
          numberOfOutputs: 1,
          outputChannelCount: [2],
        });
        node.port.onmessage = (event) => {
          const msg = event?.data;
          if (!msg || msg.type !== 'state' || msg.seq !== workletSeq || current !== context || !context) return;
          workletActive = Boolean(msg.active || msg.queuedMs > 0);
          workletUntil = msg.queuedMs > 0 ? context.currentTime + msg.queuedMs / 1000 : 0;
        };
        node.connect(bus);
        workletNode = node;
        if (volume <= 0) {
          try { node.port.postMessage({ type: 'volume', gain: 0, applyGain: false }); } catch (_) {}
        }
      } catch (_) {
        if (current === context) workletFailed = true;
      } finally {
        if (workletPromise === loader) workletPromise = null;
      }
    })();
    workletPromise = loader;
    await loader;
  }

  // Only the Listen button should call enable. Refreshes, seeks and restored
  // preferences cannot open or resume an audio device.
  async function enable() {
    let current = context;
    try {
      if (mode === 'spoken') N.narration.localVoice();
      if (!current || current.state === 'closed') {
        const Audio = root.AudioContext || root.webkitAudioContext;
        if (!Audio) {
          spokenOnly = mode === 'spoken';
          return spokenOnly;
        }
        context = current = new Audio();
        workletFailed = false;
        master = current.createGain();
        master.gain.value = volume;
        master.connect(current.destination);
      }
      if (current.state !== 'running') await current.resume();
      if (current !== context || current.state !== 'running') {
        if (current !== context) return false;
      } else {
        await ensureWorklet(current);
        if (current === context && current.state === 'running') return true;
        if (current !== context) return false;
      }
    } catch (_) { /* Some embedded hosts disable Web Audio. */ }
    if (current !== context) return false;
    disable();
    // A local voice and paced captions work without a Web Audio device.
    spokenOnly = mode === 'spoken';
    return spokenOnly;
  }

  function stop() {
    cancelTimeline?.();
    if (mode === 'spoken') N.narration.stop();
    bar = 0;
    speech.length = 0;
    speechHead = 0;
    until = queuedMs = 0;
    workletSeq += 1;
    workletUntil = 0;
    workletActive = false;
    if (workletNode) {
      try { workletNode.port.postMessage({ type: 'stop', seq: workletSeq }); } catch (_) {}
    }
    for (const voice of playing.values()) {
      voice.onended = null;
      try { voice.stop(); } catch (_) {}
      releaseVoice(voice);
    }
    for (const voice of scheduled) {
      voice.onended = null;
      try { voice.stop(); } catch (_) {}
      releaseVoice(voice);
    }
    playing.clear();
    scheduled.clear();
    clips.clear();
  }

  function disable() {
    stop();
    spokenOnly = false;
    if (workletNode) {
      try { workletNode.port.postMessage({ type: 'dispose', seq: workletSeq }); } catch (_) {}
      try { workletNode.port.onmessage = null; } catch (_) {}
      try { workletNode.disconnect(); } catch (_) {}
      workletNode = null;
    }
    workletPromise = null;
    workletFailed = false;
    if (compressor) {
      try { compressor.disconnect(); } catch (_) {}
      compressor = null;
    }
    const old = context;
    context = master = null;
    if (old && old.state !== 'closed') old.close().catch(() => {});
  }

  function setVolume(level) {
    if (!Number.isFinite(level)) return;
    volume = Math.max(0, Math.min(1, level));
    if (!volume) stop();
    if (master) master.gain.setTargetAtTime(volume, context.currentTime, 0.01);
    if (workletNode) {
      try { workletNode.port.postMessage({ type: 'volume', gain: volume, applyGain: false }); } catch (_) {}
    }
  }

  function cue(kind, voiceID, op) {
    if (isHidden()) { clips.clear(); return; }
    if (!volume || !ready() || !Object.hasOwn(motifs, kind)) return;
    if (mode === 'spoken') {
      N.narration.say(N.handoffs.cue(kind, op), false, 1, volume);
      return;
    }
    const token = kind === 'fari' && Object.hasOwn(opCodes, op) ? opCodes[op] : 0;
    // Bucket task IDs into three stereo positions. Clip and voice counts stay
    // bounded regardless of swarm size. Bursts never queue behind the cursor.
    let hash = 0;
    const sid = String(voiceID || '');
    for (let i = 0; i < sid.length; i++) hash = (hash * 31 + sid.charCodeAt(i)) >>> 0;
    const pan = token ? 0 : hash % 3 - 1;
    const key = kind + '/' + token + '/' + pan;
    if (playing.has(key) || playing.size >= 3) return;
    const maxClips = mode === 'symphony' ? MAX_CLIPS_SYMPHONY : MAX_CLIPS_CLASSIC;
    if (clips.has(key)) {
      const hit = clips.get(key);
      clips.delete(key);
      clips.set(key, hit);
    } else {
      while (clips.size >= maxClips) {
        const oldest = clips.keys().next().value;
        if (oldest === undefined) break;
        clips.delete(oldest);
      }
      clips.set(key, mode === 'symphony'
        ? N.symphony.phrase(context, [token], 0.54, token % 8, pan < 0 ? 'ada' : 'gateway', kind)
        : render(kind, token, pan));
    }
    const bus = getBus();
    if (!bus) return;
    const voice = context.createBufferSource();
    voice.buffer = clips.get(key);
    voice.connect(bus);
    voice.onended = () => {
      playing.delete(key);
      releaseVoice(voice);
    };
    playing.set(key, voice);
    voice.start();
  }

  function setMode(next) {
    if (next === mode || !['classic', 'symphony', 'spoken'].includes(next)) return;
    stop();
    mode = next;
  }

  function narrate(text, pace) {
    if (mode === 'spoken' && ready() && !isHidden()) {
      N.narration.say(text, true, speed(pace), volume);
    }
  }

  const onVisibility = () => { if (isHidden()) stop(); };
  if (typeof root.document?.addEventListener === 'function') {
    root.document.addEventListener('visibilitychange', onVisibility);
  }
  if (typeof root.addEventListener === 'function') {
    root.addEventListener('nectere:host-visibility', onVisibility);
  }

  N.listenAudio = {
    enable, disable, setVolume, stop, cue, opCodes, speak, tokenMs, pending, timeline,
    setMode, mode: () => mode, narrate,
  };
})(window);
