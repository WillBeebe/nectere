(function(root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  const isHidden = () => Boolean(root.document?.hidden || N.api?.isHostOccluded?.());

  // Cache the eligible device-local voice and invalidate on voiceschanged.
  // Only utterances marked as device-local are eligible. Never invoke the
  // platform default voice, which can route text to an online service.
  let cachedVoice = undefined;
  let boundSynth = null;
  function invalidateVoices() { cachedVoice = undefined; }
  function bindVoices(synth) {
    if (!synth || boundSynth === synth) return;
    if (boundSynth) {
      if (typeof boundSynth.removeEventListener === 'function') {
        try { boundSynth.removeEventListener('voiceschanged', invalidateVoices); } catch (_) {}
      } else if (boundSynth.onvoiceschanged === invalidateVoices) {
        try { boundSynth.onvoiceschanged = null; } catch (_) {}
      }
    }
    boundSynth = synth;
    cachedVoice = undefined;
    if (typeof synth.addEventListener === 'function') {
      try { synth.addEventListener('voiceschanged', invalidateVoices); } catch (_) {}
    } else {
      try { synth.onvoiceschanged = invalidateVoices; } catch (_) {}
    }
  }
  function localVoice() {
    try {
      const synth = root.speechSynthesis;
      if (!synth) return null;
      bindVoices(synth);
      if (cachedVoice !== undefined) return cachedVoice;
      const choices = synth.getVoices()?.filter(v =>
        v.localService === true && /^en([-_]|$)/i.test(v.lang));
      cachedVoice = choices?.find(v => v.default) || choices?.find(v => /^en-US$/i.test(v.lang)) || choices?.[0] || null;
      return cachedVoice;
    } catch (_) { return null; }
  }

  let current = null, timer = null;
  const queue = [];
  let qHead = 0;
  const qLen = () => queue.length - qHead;
  function qPop() {
    if (qHead >= queue.length) return null;
    const job = queue[qHead];
    queue[qHead] = undefined;
    qHead += 1;
    if (qHead >= queue.length) {
      queue.length = 0;
      qHead = 0;
    } else if (qHead >= 32 && qHead * 2 >= queue.length) {
      queue.splice(0, qHead);
      qHead = 0;
    }
    return job;
  }
  function qHasText(text) {
    for (let i = qHead; i < queue.length; i++) {
      if (queue[i]?.text === text) return true;
    }
    return false;
  }

  function clearUtterance(job) {
    if (!job?.voice) return;
    job.voice.onend = job.voice.onerror = job.voice.onboundary = null;
    job.voice = null;
  }
  function stop() {
    clearTimeout(timer);
    timer = null;
    queue.length = 0;
    qHead = 0;
    const job = current;
    current = null;
    if (job?.voice) {
      clearUtterance(job);
      root.speechSynthesis?.cancel();
    }
    N.soundPicker?.caption('');
  }
  function advance() {
    if (isHidden()) return stop();
    const job = current = qPop();
    if (!job) return;
    const {text, privateMessage, rate, volume} = job;
    function finish() {
      if (current !== job) return;
      clearTimeout(timer);
      timer = null;
      clearUtterance(job);
      N.soundPicker?.caption('');
      advance();
    }
    const ms = Math.max(1200, (text.length * 63 + 480) / rate);
    function captionsOnly() {
      if (current !== job) return;
      clearTimeout(timer);
      timer = null;
      clearUtterance(job);
      N.soundPicker?.caption('Captions only · ' + text, privateMessage);
      timer = setTimeout(finish, ms);
    }
    const voice = localVoice();
    if (!voice || !root.SpeechSynthesisUtterance) return captionsOnly();
    try {
      const u = job.voice = new root.SpeechSynthesisUtterance(text);
      u.voice = voice;
      u.lang = voice.lang;
      u.volume = volume;
      u.rate = rate;
      u.onboundary = e => {
        if (job === current && job.voice === u && e.name === 'word' && !isHidden())
          N.soundPicker?.word?.(e.charIndex, e.charLength);
      };
      u.onend = finish;
      u.onerror = captionsOnly;
      N.soundPicker?.caption(text, privateMessage);
      // Some hosts never report a terminal event after the sound device
      // disappears. Do not let a missing callback block the entire replay.
      timer = setTimeout(() => {
        if (current !== job) return;
        clearUtterance(job);
        root.speechSynthesis?.cancel();
        finish();
      }, 5000 + ms * 2);
      root.speechSynthesis.speak(u);
    } catch (_) { captionsOnly(); }
  }
  function say(text, privateMessage, pace, volume) {
    if (!text || !volume || isHidden()) return;
    // Public bursts get a short bounded queue. Private playback supplies a
    // single handoff and waits for its actual completion before advancing.
    if (!privateMessage && (qLen() >= 4 || current?.text === text || qHasText(text))) return;
    const rate = Math.max(.65, Math.min(2, Math.sqrt(pace)));
    queue.push({text, rate, volume, privateMessage});
    if (!current) advance();
  }
  N.narration = {say, stop, localVoice, pending: () => !!current};
})(window);
