(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});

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
  const clips = new Map(), playing = new Map();
  let context, master, volume = 0.5;
  let mode = 'classic', bar = 0, spokenOnly = false;
  const ready = () => context?.state === 'running' || (mode === 'spoken' && spokenOnly);

  // Fari wire/notation.SoundOf. The fast alphabet is two octaves above
  // concert pitch. All integer intermediates fit exactly in a JS number.
  const cell = 128;
  function rapidSymbol(frequency) {
    const step = 4 * Math.round(frequency * 1000), half = rate * 500, last = cell - 1;
    return Float32Array.from({ length: cell }, (_, i) => {
      const phase = (i * step) % (2 * half), x = phase % half;
      const wave = Math.trunc(4 * x * (half - x) / (half * half / 8192));
      const pcm = Math.trunc(wave * 4 * i * (last - i) / (last * last));
      return (phase >= half ? -pcm : pcm) / 32768;
    });
  }

  // wire/score.WriteTokens spells even zeroes and repeats. Only expand a few
  // chunks ahead. A whole 65,536-token stream would take 128 MiB as floats.
  const speech = [], scheduled = new Set();
  let alphabet, until = 0, queuedMs = 0, cancelTimeline;
  const speed = n => Number.isFinite(n) ? Math.min(4, Math.max(0.25, n)) : 1;
  // Short orchestral gestures need an audible attack, even for a one-token reply.
  const tokenMs = (n = 1, length = 0) => (mode === 'symphony' && length
    ? Math.max(8, 240 / length) : 2000 * cell / rate) / speed(n);
  const pending = () => mode === 'spoken' ? Number(N.narration.pending())
    : context ? queuedMs + Math.max(0, until - context.currentTime) * 1000 : 0;

  function orchestrate() {
    // Only render a few phrases ahead. A phrase can ring into the next
    // without moving the playhead, accumulating unbounded nodes or changing
    // pitch at higher playback speeds.
    while (speech.length && scheduled.size < 24 && until < context.currentTime + 1.85) {
      const msg = speech[0];
      const n = Math.min(msg.tokens.length - msg.offset, Math.max(1, Math.round(512/msg.ms)));
      const symbols = msg.tokens.subarray(msg.offset, msg.offset+n);
      const ms = n * msg.ms;
      const voice = context.createBufferSource();
      voice.buffer = N.symphony.phrase(context, symbols, ms/1000, bar++, msg.role);
      msg.offset += n;
      if (msg.offset === msg.tokens.length) speech.shift();
      voice.connect(master);
      scheduled.add(voice);
      voice.onended = () => {
        scheduled.delete(voice);
        voice.disconnect();
        refill();
      };
      const start = Math.max(until, context.currentTime);
      voice.start(start);
      until = start + ms/1000;
      queuedMs = speech.length ? Math.max(0, queuedMs-ms) : 0;
    }
  }

  function classicClip(symbols, mix, sample = 0) {
    alphabet ||= hz.map(rapidSymbol);
    const clip = mix || context.createBuffer(2, 2 * cell * symbols.length, rate);
    const left = clip.getChannelData(0), right = clip.getChannelData(1);
    const write = (channel, wave, at) => {
      if (!mix) channel.set(wave, at);
      else for (let i = 0; i < cell; i++) channel[at+i] += wave[i];
    };
    for (let i = 0; i < symbols.length; i++) {
      const t = symbols[i], j = sample + 2 * cell * i;
      write(left, alphabet[t >>> 12], j);
      write(right, alphabet[(t >>> 8) & 15], j);
      write(left, alphabet[(t >>> 4) & 15], j + cell);
      write(right, alphabet[t & 15], j + cell);
    }
    return clip;
  }

  function refill() {
    if (root.document?.hidden) return stop();
    if (mode === 'symphony') return orchestrate();
    while (speech.length && scheduled.size < 3) {
      const pace = speech[0].pace;
      const batch = new Uint16Array(64);
      let n = 0;
      while (n < batch.length && speech[0]?.pace === pace) {
        const msg = speech[0];
        const take = Math.min(batch.length - n, msg.tokens.length - msg.offset);
        batch.set(msg.tokens.subarray(msg.offset, msg.offset + take), n);
        n += take;
        msg.offset += take;
        if (msg.offset === msg.tokens.length) speech.shift();
      }
      const voice = context.createBufferSource();
      voice.buffer = classicClip(batch.subarray(0, n));
      voice.playbackRate.value = pace;
      voice.connect(master);
      scheduled.add(voice);
      voice.onended = () => {
        scheduled.delete(voice);
        voice.disconnect();
        refill();
      };
      const start = Math.max(until, context.currentTime), ms = n * tokenMs(pace);
      voice.start(start);
      until = start + ms / 1000;
      queuedMs = speech.length ? queuedMs - ms : 0;
    }
  }

  function speak(tokens, multiplier = 1, role = '') {
    if (!volume || context?.state !== 'running' || root.document?.hidden || !tokens?.length) return;
    if (!(tokens instanceof Uint16Array)) {
      if (!Array.isArray(tokens)) return;
      for (const t of tokens) if (!Number.isInteger(t) || t < 0 || t > 65535) return;
    }
    if (mode === 'spoken') return;
    if (mode === 'symphony') {
      const ms = tokenMs(multiplier, tokens.length);
      speech.push({tokens:new Uint16Array(tokens), offset:0, ms, role});
      queuedMs += tokens.length * ms;
      return refill();
    }
    speech.push({ tokens: new Uint16Array(tokens), offset: 0, pace: speed(multiplier) });
    queuedMs += tokens.length * tokenMs(multiplier);
    refill();
  }

  // Timed playback uses the device clock. All public offsets, including a
  // negative live pre-roll, are milliseconds in the original recording.
  // Immutable token views belong to the unlocked player until stop.
  function timeline(entries, multiplier = 1, fromMs = 0) {
    if (!volume || context?.state !== 'running' || root.document?.hidden ||
        mode === 'spoken' || !Number.isFinite(fromMs)) return null;
    stop();
    const pace = speed(multiplier), music = mode === 'symphony';
    const start = context.currentTime + .03, tail = music ? 1250*pace : 0;
    let stoppedAt;
    const position = () => stoppedAt ?? fromMs + Math.max(0, context.currentTime-start) * 1000 * pace;
    const queue = [];
    let head = 0, active = [], nextBar = 0, duration = 0, timer;
    // Concurrent turns can coincide down to the sample. Keep the classic
    // PCM untouched at normal levels and tame peaks on the shared bus.
    const bus = context.createDynamicsCompressor();
    bus.threshold.value = -6;
    bus.knee.value = 3;
    bus.attack.value = .001;
    bus.connect(master);
    function cancel() {
      stoppedAt = position();
      root.clearTimeout(timer);
      queue.length = active.length = 0;
      bus.disconnect();
      cancelTimeline = null;
    }
    cancelTimeline = cancel;

    // Mix a short window of starts into a single source. A burst of many
    // tiny parts cannot consume a Web Audio node per frame. Long silences
    // never allocate PCM. Classic changes pitch with speed, Symphony keeps
    // concert pitch and adjusts phrase duration instead.
    function schedule(batch, now) {
      const first = batch.reduce((min, b) => Math.min(min, b.at), Infinity);
      const scale = music ? pace : 1;
      let length = 0;
      for (const b of batch) {
        b.sample = Math.round((b.at-first) * rate / (1000*scale));
        const count = music ? Math.ceil(rate*(b.ms/(1000*pace)+1.25)) : b.tokens.length*2*cell;
        length = Math.max(length, b.sample + count);
      }
      const mix = context.createBuffer(2, length, rate);
      for (const b of batch) {
        if (!music) {
          classicClip(b.tokens, mix, b.sample);
          continue;
        }
        const clip = N.symphony.phrase(context, b.tokens, b.ms/(1000*pace), b.bar, b.role);
        for (let ch = 0; ch < 2; ch++) {
          const input = clip.getChannelData(ch), output = mix.getChannelData(ch);
          for (let i = 0; i < input.length; i++) output[b.sample+i] += input[i];
        }
      }
      const voice = context.createBufferSource();
      voice.buffer = mix;
      voice.playbackRate.value = music ? 1 : pace;
      voice.connect(bus);
      scheduled.add(voice);
      voice.onended = () => { scheduled.delete(voice); voice.disconnect(); };
      const at = Math.max(first, now);
      voice.start(start + (at-fromMs)/(1000*pace), (at-first)/(1000*scale));
    }

    function pump() {
      if (cancelTimeline !== cancel) return;
      if (root.document?.hidden) return stop();
      const now = position(), through = now + 125*pace, batch = [];
      while (head < queue.length && queue[head].at <= through) active.push(queue[head++]);
      if (head === queue.length) head = queue.length = 0;
      let next = queue[head]?.at ?? Infinity;
      active = active.filter(msg => {
        const {at, tokens, role, width, ms} = msg;
        // Retain the original bar number when seeking. Ignore expired
        // blocks after a late timer so the mix window stays bounded.
        const skip = Math.max(0, Math.floor((now-at-tail)/(width*ms)));
        msg.offset = Math.max(msg.offset, skip*width);
        while (msg.offset < tokens.length) {
          const when = at + msg.offset*ms;
          if (when > through) {
            next = Math.min(next, when);
            return true;
          }
          const part = tokens.subarray(msg.offset, msg.offset+width);
          if (when + ms*part.length + tail > now) {
            batch.push({at:when, tokens:part, ms:ms*part.length, bar:msg.bar+msg.offset/width, role});
          }
          msg.offset += part.length;
        }
        return false;
      });
      if (batch.length) schedule(batch, now);
      if (Number.isFinite(next)) timer = root.setTimeout(pump,
        Math.max(10, Math.min(30000, (next-position())/pace-95)));
    }
    function append(list) {
      if (cancelTimeline !== cancel) return;
      let reorder = false;
      for (const {at, tokens, role} of list) {
        if (!Number.isFinite(at) || at < 0) continue;
        // A silent delivery still extends the recording, without a timer
        // or a bar of its own.
        if (tokens == null || !tokens.length) {
          duration = Math.max(duration, at);
          continue;
        }
        if (!(tokens instanceof Uint16Array)) continue;
        const ms = tokenMs(1, tokens.length);
        duration = Math.max(duration, at + tokens.length*ms);
        const width = music ? Math.max(1, Math.round(512*pace/ms)) : 64;
        if (at + tokens.length*ms + tail > fromMs) {
          if (queue.length > head && at < queue[queue.length-1].at) reorder = true;
          queue.push({at, tokens, role, ms, width, bar:nextBar, offset:0});
        }
        nextBar += Math.ceil(tokens.length/width);
      }
      // An earlier observation from a different gateway can arrive later.
      // Keep already scheduled starts intact and ties in arrival order.
      if (reorder) {
        queue.splice(0, head);
        head = 0;
        queue.sort((a,b) => a.at-b.at);
      }
      root.clearTimeout(timer);
      pump();
    }
    append(entries);
    return {position, append, duration:()=>duration};
  }

  function pluck(channel, start, symbol, level) {
    const step = 2 * Math.PI * hz[symbol] / rate;
    for (let i = 0; i < decay; i++) {
      const t = i / decay, phase = step * i;
      const envelope = Math.min(1, i / 160) * (1 - t) ** 3;
      channel[start + i] += level * envelope * (Math.sin(phase) + 0.18 * (1 - t) * Math.sin(2 * phase));
    }
  }

  function render(kind, token, pan) {
    const notes = motifs[kind];
    const clip = context.createBuffer(2, beat * (notes.length - 1) + decay, rate);
    const left = clip.getChannelData(0), right = clip.getChannelData(1);
    if (token) {
      // Slow down the two stereo cells of a Fari uint16. High byte first,
      // high nibble on the left. Leading zeroes sound C3 in both channels.
      for (const [i, byte] of [token >> 8, token & 255].entries()) {
        pluck(left, i * beat, byte >> 4, 0.13);
        pluck(right, i * beat, byte & 15, 0.13);
      }
    } else {
      notes.forEach((symbol, i) => {
        pluck(left, i * beat, symbol, 0.13 - pan * 0.035);
        pluck(right, i * beat, symbol, 0.13 + pan * 0.035);
      });
    }
    return clip;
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
        master = current.createGain();
        master.gain.value = volume;
        master.connect(current.destination);
      }
      if (current.state !== 'running') await current.resume();
      if (current === context && current.state === 'running') return true;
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
    until = queuedMs = 0;
    for (const voice of [...playing.values(), ...scheduled]) {
      voice.onended = null;
      voice.stop();
      voice.disconnect();
    }
    playing.clear();
    scheduled.clear();
  }

  function disable() {
    stop();
    spokenOnly = false;
    clips.clear();
    const old = context;
    context = master = null;
    if (old && old.state !== 'closed') old.close().catch(() => {});
  }

  function setVolume(level) {
    if (!Number.isFinite(level)) return;
    volume = Math.max(0, Math.min(1, level));
    if (!volume) stop();
    if (master) master.gain.setTargetAtTime(volume, context.currentTime, 0.01);
  }

  function cue(kind, voiceID, op) {
    if (!volume || !ready() || root.document?.hidden || !Object.hasOwn(motifs, kind)) return;
    if (mode === 'spoken') {
      N.narration.say(N.handoffs.cue(kind, op), false, 1, volume);
      return;
    }
    const token = kind === 'fari' && Object.hasOwn(opCodes, op) ? opCodes[op] : 0;
    // Bucket task IDs into three stereo positions. Clip and voice counts stay
    // bounded regardless of swarm size. Bursts never queue behind the cursor.
    let hash = 0;
    for (const ch of String(voiceID || '')) hash = (hash * 31 + ch.charCodeAt(0)) >>> 0;
    const pan = token ? 0 : hash % 3 - 1;
    const key = kind + '/' + token + '/' + pan;
    if (playing.has(key) || playing.size >= 3) return;
    if (!clips.has(key)) {
      clips.set(key, mode === 'symphony'
        ? N.symphony.phrase(context, [token], .54, token % 8, pan < 0 ? 'ada' : 'gateway', kind)
        : render(kind, token, pan));
    }
    const voice = context.createBufferSource();
    voice.buffer = clips.get(key);
    voice.connect(master);
    voice.onended = () => playing.delete(key);
    playing.set(key, voice);
    voice.start();
  }

  function setMode(next) {
    if (next === mode || !['classic','symphony','spoken'].includes(next)) return;
    stop();
    clips.clear();
    mode = next;
  }
  function narrate(text, pace) {
    if (mode === 'spoken' && ready()) {
      N.narration.say(text, true, speed(pace), volume);
    }
  }
  N.listenAudio = { enable, disable, setVolume, stop, cue, opCodes, speak, tokenMs, pending, timeline,
    setMode, mode:()=>mode, narrate };
})(window);
