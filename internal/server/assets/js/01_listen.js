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
  let alphabet, until = 0, queuedMs = 0;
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
      const clip = context.createBuffer(2, 2 * cell * n, rate);
      const left = clip.getChannelData(0), right = clip.getChannelData(1);
      for (let i = 0; i < n; i++) {
        const t = batch[i], j = 2 * cell * i;
        left.set(alphabet[t >>> 12], j);
        right.set(alphabet[(t >>> 8) & 15], j);
        left.set(alphabet[(t >>> 4) & 15], j + cell);
        right.set(alphabet[t & 15], j + cell);
      }
      const voice = context.createBufferSource();
      voice.buffer = clip;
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
    alphabet ||= hz.map(rapidSymbol);
    speech.push({ tokens: new Uint16Array(tokens), offset: 0, pace: speed(multiplier) });
    queuedMs += tokens.length * tokenMs(multiplier);
    refill();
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
  N.listenAudio = { enable, disable, setVolume, stop, cue, opCodes, speak, tokenMs, pending,
    setMode, mode:()=>mode, narrate };
})(window);
