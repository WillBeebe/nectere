(function(root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  // Only utterances marked as device-local are eligible. Never invoke the
  // platform default voice, which can route text to an online service.
  function localVoice() {
    try {
      const choices = root.speechSynthesis?.getVoices().filter(v =>
        v.localService === true && /^en([-_]|$)/i.test(v.lang));
      return choices?.find(v => v.default) || choices?.find(v => /^en-US$/i.test(v.lang)) || choices?.[0];
    } catch (_) { return null; }
  }
  let current, timer;
  const queue = [];
  function clearUtterance(job) {
    if (!job?.voice) return;
    job.voice.onend = job.voice.onerror = job.voice.onboundary = null;
    job.voice = null;
  }
  function stop() {
    clearTimeout(timer);
    queue.length = 0;
    const job = current;
    current = null;
    if (job?.voice) {
      clearUtterance(job);
      root.speechSynthesis.cancel();
    }
    N.soundPicker?.caption('');
  }
  function advance() {
    if (root.document?.hidden) return stop();
    const job = current = queue.shift();
    if (!job) return;
    const {text, privateMessage, rate, volume} = job;
    function finish() {
      if (current !== job) return;
      clearTimeout(timer);
      clearUtterance(job);
      N.soundPicker?.caption('');
      advance();
    }
    const ms = Math.max(1200, (text.length*63+480)/rate);
    function captionsOnly() {
      if (current !== job) return;
      clearTimeout(timer);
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
        if (job === current && job.voice === u && e.name === 'word')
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
        root.speechSynthesis.cancel();
        finish();
      }, 5000+ms*2);
      root.speechSynthesis.speak(u);
    } catch (_) { captionsOnly(); }
  }
  function say(text, privateMessage, pace, volume) {
    if (!text || !volume || root.document?.hidden) return;
    // Public bursts get a short bounded queue. Private playback supplies a
    // single handoff and waits for its actual completion before advancing.
    if (!privateMessage && (queue.length >= 4 || current?.text === text || queue.some(item => item.text === text))) return;
    const rate = Math.max(.65, Math.min(2, Math.sqrt(pace)));
    queue.push({text, rate, volume, privateMessage});
    if (!current) advance();
  }
  N.narration = {say, stop, localVoice, pending:()=>!!current};
})(window);
