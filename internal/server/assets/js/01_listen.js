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
      if (!current || current.state === 'closed') {
        const Audio = root.AudioContext || root.webkitAudioContext;
        if (!Audio) return false;
        context = current = new Audio();
        master = current.createGain();
        master.gain.value = volume;
        master.connect(current.destination);
      }
      if (current.state !== 'running') await current.resume();
      if (current === context && current.state === 'running') return true;
    } catch (_) { /* Some embedded hosts disable Web Audio. */ }
    if (current === context) disable();
    return false;
  }

  function stop() {
    for (const voice of playing.values()) {
      voice.onended = null;
      voice.stop();
      voice.disconnect();
    }
    playing.clear();
  }

  function disable() {
    stop();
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
    if (!volume || context?.state !== 'running' || root.document?.hidden || !Object.hasOwn(motifs, kind)) return;
    const token = kind === 'fari' && Object.hasOwn(opCodes, op) ? opCodes[op] : 0;
    // Bucket task IDs into three stereo positions. Clip and voice counts stay
    // bounded regardless of swarm size. Bursts never queue behind the cursor.
    let hash = 0;
    for (const ch of String(voiceID || '')) hash = (hash * 31 + ch.charCodeAt(0)) >>> 0;
    const pan = token ? 0 : hash % 3 - 1;
    const key = kind + '/' + token + '/' + pan;
    if (playing.has(key) || playing.size >= 3) return;
    if (!clips.has(key)) clips.set(key, render(kind, token, pan));
    const voice = context.createBufferSource();
    voice.buffer = clips.get(key);
    voice.connect(master);
    voice.onended = () => playing.delete(key);
    playing.set(key, voice);
    voice.start();
  }

  N.listenAudio = { enable, disable, setVolume, stop, cue, opCodes };
})(window);
