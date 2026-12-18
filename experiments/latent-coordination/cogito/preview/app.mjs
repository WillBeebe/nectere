import { parseTurn, decide, packLessons, DEFAULT_LESSONS } from './core/model.mjs';
import { drawOrb } from './orb.mjs';

const el = id => document.getElementById(id);
const packed = packLessons(DEFAULT_LESSONS);
const words = ['zero','one','two'];
const samplePrompt = 'Say two numbers from one to seven. Try “three and seven.”';
const complete = pair => Boolean(pair?.x && pair?.y);
const Speech = window.SpeechRecognition || window.webkitSpeechRecognition;
const mediaURL = name => new URL('./assets/' + name, import.meta.url);
let pair = null, generation = 0, source, context, recognizer, session, muted = false;
let timers = new Set();

function label(button, icon, text) {
  button.querySelector('use').setAttribute('href', '#' + icon);
  if (text) button.querySelector('span').textContent = text;
}
function status(state, phase, title, caption) {
  document.body.dataset.state = state;
  el('phase').textContent = phase;
  el('headline').textContent = title;
  el('caption').textContent = caption;
  const recording = state === 'listen';
  const sample = state === 'sample';
  label(el('talk'), recording ? 'stop' : 'mic', recording ? 'Stop' : 'Start talking');
  label(el('sample'), sample ? 'stop' : 'play', sample ? 'Stop sample' : 'Try a sample');
}
function show(p) {
  el('x').textContent = p?.x ?? '–';
  el('y').textContent = p?.y ?? '–';
  el('route').textContent = complete(p) ? decide(p.x, p.y, packed) : '–';
}
function later(fn, delay) {
  const id = setTimeout(() => { timers.delete(id); fn(); }, delay);
  timers.add(id);
  return id;
}
function stopRecognition() {
  const prev = recognizer;
  recognizer = null;
  if (prev) { try { prev.abort(); } catch { /* The service may already be closed. */ } }
}
function stopAudio() {
  if (source) {
    source.onended = null;
    source.stop();
    source = null;
  }
}
function cancel() {
  ++generation;
  for (const id of timers) clearTimeout(id);
  timers.clear();
  session?.abort();
  session = new AbortController();
  stopRecognition();
  stopAudio();
  show(pair);
  return generation;
}
function idle() {
  cancel();
  if (complete(pair)) status('idle','Ready','Route ' + words[decide(pair.x,pair.y,packed)], 'Say a new pair or try “actually, make that one.”');
  else if (pair?.x || pair?.y) partial();
  else status('idle','Ready','Talk to Cogito',samplePrompt);
}
function partial() {
  if (pair?.x || pair?.y) status('idle','Waiting','What’s the ' + (pair.x ? 'second' : 'first') + ' number?', 'Tap Start talking or type the missing number from one to seven.');
  else status('idle','Try again','I need two numbers',samplePrompt);
}
function initSound() {
  try {
    context ??= new (window.AudioContext || window.webkitAudioContext)();
    if (context.state !== 'running') context.resume().catch(() => {});
  } catch { /* Transcripts and typing still work without sound. */ }
}
const clips = new Map();
async function clip(name) {
  if (!context) throw Error('Audio unavailable');
  if (!clips.has(name)) {
    const file = await fetch(mediaURL(name + '.wav'));
    if (!file.ok) throw Error('Audio missing');
    clips.set(name, await context.decodeAudioData(await file.arrayBuffer()));
  }
  return clips.get(name);
}
function play(buffer, done) {
  stopAudio();
  source = context.createBufferSource();
  source.buffer = buffer;
  source.connect(context.destination);
  source.onended = () => { source = null; done?.(); };
  source.start();
}
const payload = (x,y) => ({
  model: 'cogito-voice-109',
  messages: [{role:'user',content:x + ' and ' + y}],
  fari_packed: packed
});
async function request(body, signal) {
  const res = await fetch('/v1/chat/completions', {
    method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify(body), signal
  });
  if (!res.ok) throw Error('Request failed (' + res.status + ')');
  const data = await res.json();
  if (![0,1,2].includes(data.fari?.route)) throw Error('Unexpected result');
  return data;
}
async function commit(p, origin) {
  const id = cancel();
  pair = p;
  show(p);
  if (!complete(p)) return partial();
  const {x,y} = p;
  const route = decide(x,y,packed);
  status('wait','Deciding','Checking the route…',x + ' and ' + y);
  const audio = muted ? null : clip(route).catch(() => null);
  const controller = session;
  const limit = later(() => controller.abort(), 2500);
  let backend = 'Decision API';
  try {
    const {fari} = await request(payload(x,y),controller.signal);
    if (fari.x !== x || fari.y !== y || fari.route !== route) throw Error('Mismatch');
  } catch {
    backend = 'Local fallback';
  }
  clearTimeout(limit);
  if (id !== generation) return;
  el('mode').textContent = backend + ' · ' + x + ' and ' + y + ' → route ' + route;
  const title = 'Route ' + words[route];
  const detail = (p.corrected ? 'Corrected to ' : 'For ') + x + ' and ' + y + '. Try “actually, make that ' + (y === 7 ? 'one' : 'seven') + '.”';
  const final = (text = detail) => status('idle', backend === 'Local fallback' ? backend : origin + ' · Complete', title, text);
  final();
  const sound = await audio;
  if (id !== generation || muted) return;
  if (!sound || context.state !== 'running') return final('Audio unavailable. ' + detail);
  status('reply','Speaking',title,detail);
  play(sound, () => final());
}

el('compose').onsubmit = event => {
  event.preventDefault();
  const text = el('text').value.trim();
  if (!text) return el('text').focus();
  initSound();
  el('text').value = '';
  commit(parseTurn(text,pair), 'Text');
};
el('reset').onclick = () => {
  pair = null;
  el('text').value = '';
  el('mode').textContent = '';
  idle();
};
el('volume').onclick = () => {
  muted = !muted;
  const name = muted ? 'Enable spoken replies' : 'Mute spoken replies';
  el('volume').title = name;
  el('volume').setAttribute('aria-label',name);
  label(el('volume'),muted ? 'mute' : 'sound');
  if (muted && document.body.dataset.state === 'reply') idle();
};

function micProblem(reason) {
  cancel();
  status('idle','Voice paused','Try typing or dictating',reason + ' You can also use on-device recognition below.');
}
el('talk').onclick = () => {
  if (recognizer) return idle();
  const id = cancel();
  if (!Speech) {
    micProblem('This browser doesn’t offer speech recognition.');
    return el('text').focus();
  }
  initSound();
  let quiet, current, lastText = '', lastChange = 0;
  const finish = () => {
    if (id !== generation) return;
    if (current) commit(current,'Voice');
    else micProblem('No speech detected.');
  };
  function schedule() {
    clearTimeout(quiet);
    const gap = complete(current) ? 800 : 1600;
    quiet = later(finish, Math.max(0, gap - (performance.now()-lastChange)));
  }
  try {
    const mic = recognizer = new Speech();
    mic.lang = 'en-US';
    mic.continuous = true;
    mic.interimResults = true;
    status('listen','Starting','Allow microphone access', 'You can stop listening at any time.');
    mic.onstart = () => {
      if (mic !== recognizer) return;
      status('listen','Listening','I’m listening…',samplePrompt);
      later(() => { if (mic === recognizer) finish(); }, 20000);
    };
    mic.onresult = e => {
      if (mic !== recognizer) return;
      const parts = Array.from(e.results);
      lastText = parts.map(r => r[0].transcript.trim()).join(' ');
      lastChange = performance.now();
      current = parseTurn(lastText,pair);
      show(current);
      status('listen','Listening',complete(current) ? 'Checking for corrections…' : 'I’m listening…',lastText || samplePrompt);
      clearTimeout(quiet);
      if (parts.length && parts.every(p => p.isFinal)) schedule();
    };
    mic.onspeechstart = () => { if (mic === recognizer) clearTimeout(quiet); };
    mic.onerror = e => {
      if (mic !== recognizer) return;
      const reasons = {'not-allowed':'Microphone access was denied.', 'no-speech':'No speech detected.', 'audio-capture':'No microphone was found.', network:'Speech service unavailable.'};
      micProblem(reasons[e.error] || 'Voice input is unavailable here.');
    };
    mic.onend = () => {
      if (mic !== recognizer) return;
      recognizer = null;
      if (lastText) {
        status('wait','Checking','Finishing your turn…',lastText);
        schedule();
      } else micProblem('No speech detected.');
    };
    mic.start();
  } catch { micProblem('Speech input could not start.'); }
};
el('sample').onclick = async () => {
  if (document.body.dataset.state === 'sample') return idle();
  initSound();
  const id = cancel();
  show(null);
  status('sample','Recorded sample','Listen for the correction','Watch the route change when the speaker says “no.”');
  try {
    const [trace, audio] = await Promise.all([
      fetch(mediaURL('changes.json')).then(r => r.json()), clip('example').catch(() => null)
    ]);
    if (id !== generation) return;
    if (audio && context.state === 'running') play(audio);
    for (const [ms, text] of trace) later(() => {
      if (!text) return;
      const p = parseTurn(text);
      show(p);
      const title = p.corrected && !complete(p) ? 'Withdrawing the route' :
        complete(p) ? 'Tentative route ' + words[decide(p.x,p.y,packed)] : 'Listening to the sample';
      status('sample','Recorded sample',title,'“' + text + '”');
    },ms);
    later(() => commit(parseTurn(trace.at(-1)[1]),'Sample'), (audio?.duration ?? 4.88)*1000 + 800);
  } catch {
    if (id === generation) status('idle','Sample unavailable','Try a typed pair',samplePrompt);
  }
};

el('examples').textContent = ['A','B'].map((name,i) => 'Teacher ' + name + ' · ' + packed[i] + '\n' +
  DEFAULT_LESSONS.slice(2*i,2*i+2).map(([x,y,r]) => '('+x+', '+y+') → '+r).join('    ')).join('\n\n');
const demo = payload(3,7);
el('payload').textContent = JSON.stringify(demo,null,2);
el('tryApi').onclick = async () => {
  el('tryApi').disabled = true;
  el('apiResult').textContent = 'Requesting…';
  try {
    const data = await request(demo,AbortSignal.timeout(8000));
    el('apiResult').textContent = JSON.stringify({message:data.choices[0].message, fari:data.fari},null,2);
  } catch { el('apiResult').textContent = 'Could not reach the decision API. Try again.'; }
  finally { el('tryApi').disabled = false; }
};
document.querySelectorAll('[data-panel]').forEach(button => {
  button.onclick = () => {
    if (['sample','listen','reply','wait'].includes(document.body.dataset.state)) idle();
    const panel = el(button.dataset.panel);
    if (panel.id === 'ear') startEar();
    panel.showModal();
  };
});
window.addEventListener('pagehide', () => { idle(); el('ear').close(); });
drawOrb(el('orb'));

// This path never uses a remote speech service. Each guess needs confirmation.
let captureId = 0, stream, recorder, input, watchdog, worklet, candidate, first;
function stopEar(stopPlayback = true) {
  ++captureId;
  clearTimeout(watchdog);
  stream?.getTracks().forEach(track => track.stop());
  stream = null;
  if (recorder) {
    recorder.port.onmessage = null;
    recorder.disconnect();
    recorder = null;
  }
  input?.disconnect();
  input = null;
  if (stopPlayback) stopAudio();
  el('record').textContent = 'Record digit';
  el('earExample').disabled = false;
}
function entry() {
  el('entry').textContent = first ? 'First digit is ' + first + '. Record the second digit.' : 'Record the first digit of a new pair.';
}
function startEar() {
  stopEar();
  first = pair?.x && !pair.y ? pair.x : null;
  entry();
  el('use').disabled = true;
  el('guess').textContent = 'Ready for one digit';
}
function captureFailure(id, message) {
  if (id !== captureId) return;
  stopEar();
  el('guess').textContent = message;
}
async function analyze(id, buffer) {
  const {recognize} = await import('./ear/ear.mjs');
  // Use the browser's resampler to match the training rate.
  const off = new OfflineAudioContext(1,Math.ceil(buffer.duration*16000),16000);
  const node = off.createBufferSource();
  node.buffer = buffer;
  node.connect(off.destination);
  node.start();
  const pcm = (await off.startRendering()).getChannelData(0);
  if (id !== captureId) return;
  const start = performance.now();
  candidate = recognize(pcm);
  const elapsed = performance.now() - start;
  el('guess').textContent = candidate
    ? 'Guess: ' + candidate.digit + (candidate.accepted ? '' : ' · uncertain') + ' · ' + (elapsed < .1 ? '<0.1' : elapsed.toFixed(1)) + ' ms to classify'
    : 'No clear audio. Please try again.';
  el('use').disabled = !candidate;
  el('earExample').disabled = false;
  el('record').textContent = 'Record digit';
}
el('record').onclick = async () => {
  const wasRecording = el('record').textContent === 'Cancel';
  stopEar();
  if (wasRecording) {
    el('guess').textContent = 'Recording canceled.';
    return;
  }
  initSound();
  const id = captureId;
  el('use').disabled = true;
  el('earExample').disabled = true;
  el('record').textContent = 'Cancel';
  el('guess').textContent = 'Preparing microphone…';
  try {
    if (!context?.audioWorklet || !navigator.mediaDevices?.getUserMedia) throw Error();
    worklet ??= context.audioWorklet.addModule(new URL('./recorder.mjs',import.meta.url));
    await worklet;
    if (id !== captureId) return;
    const mic = await navigator.mediaDevices.getUserMedia({audio:{channelCount:1}, video:false});
    if (id !== captureId) return mic.getTracks().forEach(t => t.stop());
    stream = mic;
    watchdog = setTimeout(() => captureFailure(id,'The microphone timed out. Try again.'),4500);
    input = context.createMediaStreamSource(stream);
    recorder = new AudioWorkletNode(context,'capture-digit');
    recorder.port.onmessage = event => {
      if (id !== captureId) return;
      stopEar();
      const current = captureId;
      const buffer = context.createBuffer(1,event.data.length,context.sampleRate);
      buffer.copyToChannel(event.data,0);
      el('guess').textContent = 'Classifying…';
      analyze(current,buffer).catch(() => captureFailure(current,'Could not classify this audio.'));
    };
    input.connect(recorder).connect(context.destination);
    el('guess').textContent = 'Listening… say one digit now.';
  } catch {
    captureFailure(id,'Microphone unavailable. Check access or test with a synthetic voice.');
  }
};
el('earExample').onclick = async () => {
  stopEar();
  initSound();
  const id = captureId;
  el('use').disabled = true;
  el('earExample').disabled = true;
  el('guess').textContent = 'Testing a recorded “three”…';
  try {
    const digit = await clip('digit');
    if (id !== captureId) return;
    if (context.state === 'running') play(digit);
    await analyze(id,digit);
  } catch { captureFailure(id,'Could not load the example.'); }
};
el('use').onclick = () => {
  if (!candidate) return;
  stopEar();
  const n = candidate.digit;
  candidate = null;
  el('use').disabled = true;
  if (first) {
    el('ear').close();
    commit(parseTurn(first+' and '+n),'On device');
  } else {
    first = n;
    el('guess').textContent = 'Ready for another digit';
    entry();
  }
};
el('ear').onclose = () => { if (!el('ear').open) stopEar(document.body.dataset.state !== 'reply'); };
el('ear').oncancel = () => stopEar();
document.addEventListener('visibilitychange',() => {
  if (!document.hidden) return;
  if (el('ear').open) el('ear').close();
  if (recognizer || ['sample','wait','reply'].includes(document.body.dataset.state)) idle();
});
