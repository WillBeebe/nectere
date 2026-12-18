'use strict';
const $ = id => document.getElementById(id);
const quick = $('quick');
const talk = $('talk'), hands = $('hands'), demo = $('demo'), input = $('input');
let socket, connected = false, phase = 'connecting', serial = 0, active = 0, generation = 0;
let ctx, loaded, muted = false, stream, capture, source, cursor = 0, level = 0;
let human, reply, pendingSample, demoIndex = null, serverDone = false, timer, ending;
let messages = 0;
const playing = new Set();
const replySources = new Map([
  ['fari', 'Fari peer'],
  ['base', '0.6B base'],
  ['tuned', '0.6B + adapter'],
  ['large', '4B base'],
  ['large-tuned', '4B + adapter'],
]);
const phases = {
  connecting: ['Connecting…', 'Starting a private conversation on this Mac.', 'Talk'],
  disconnected: ['Disconnected', 'Reconnect for a new chat. The previous memory has closed.', 'Reconnect'],
  idle: ['Talk to Cogito', 'Say hello, tell me a fact, or ask where something is.', 'Start talking'],
  starting: ['Getting ready', 'Waiting for your input…', 'Cancel'],
  listening: ['Listening', 'Speak naturally. Pause to send, or tap Finish.', 'Finish'],
  example: ['Listening', 'Recognizing a synthetic voice on this Mac.', 'Stop'],
  thinking: ['Thinking', 'Preparing a reply…', 'Stop'],
  speaking: ['Speaking', 'You can interrupt or type another message.', 'Interrupt'],
};

function setPhase(next) {
  document.body.dataset.phase = phase = next;
  const [title, hint, label] = phases[next];
  $('mode').textContent = demoIndex !== null ? 'EXAMPLE ' + (demoIndex + 1) + ' OF 3' : 'LOCAL VOICE';
  $('headline').textContent = title;
  $('hint').textContent = hint;
  talk.querySelector('span').textContent = label;
  talk.querySelector('use').setAttribute('href', ['idle','connecting','disconnected'].includes(next) ? '#mic' : '#stop');
  talk.disabled = !connected && next !== 'disconnected';
  demo.disabled = next !== 'idle';
  hands.disabled = !connected || demoIndex !== null;
  quick.disabled = !connected;
  input.disabled = !connected;
  $('submit').disabled = !connected || !input.value.trim();
  for (const b of $('samples').children) b.disabled = !connected;
}

function notice(value = '') {
  $('notice').textContent = value;
  $('notice').hidden = !value;
}
function send(command) {
  if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify(command));
}
function bubble(name, mine) {
  $('intro').hidden = true;
  const item = document.createElement('article');
  if (mine) item.className = 'mine partial';
  const label = document.createElement('strong');
  label.textContent = name;
  const text = document.createElement('p');
  item.append(label, text);
  $('messages').append(item);
  return text;
}
function scrollToLast() { $('log').scrollTop = $('log').scrollHeight; }
function releaseMic() {
  clearTimeout(ending);
  if (capture) capture.port.onmessage = null;
  source?.disconnect();
  capture?.disconnect();
  stream?.getTracks().forEach(t => t.stop());
  stream = source = capture = null;
}
function silence() {
  for (const node of playing) { node.onended = null; node.stop(); node.disconnect(); }
  playing.clear();
  cursor = 0;
}
function stopTurn() {
  generation++;
  clearTimeout(timer);
  if (active) send({type: 'cancel'});
  if (human?.parentElement?.classList.contains('partial')) human.parentElement.remove();
  if (!$('messages').childElementCount) $('intro').hidden = false;
  active = 0;
  serverDone = false;
  demoIndex = pendingSample = null;
  human = reply = null;
  hands.checked = false;
  releaseMic();
  silence();
  setPhase(connected ? 'idle' : 'disconnected');
}
function fail(message) { stopTurn(); notice(message); }
function drained() {
  if (!active || !serverDone || playing.size) return;
  const next = demoIndex === null ? null : demoIndex + 1;
  active = 0;
  serverDone = false;
  human = reply = pendingSample = null;
  cursor = 0;
  if (next !== null && next < 3) {
    timer = setTimeout(() => playDemo(next), 450);
    return;
  }
  demoIndex = null;
  setPhase('idle');
  if (hands.checked && !document.hidden) timer = setTimeout(() => listen(), 450);
}
async function audio() {
  if (!ctx || ctx.state === 'closed') {
    ctx = new AudioContext();
    loaded = false;
  }
  if (ctx.state !== 'running') await ctx.resume();
  if (ctx.state !== 'running') throw Error('Audio unavailable');
}
function queue(buffer, isPrompt = false) {
  if (!ctx || (muted && !isPrompt)) return;
  const node = ctx.createBufferSource();
  node.buffer = buffer;
  node.connect(ctx.destination);
  playing.add(node);
  node.onended = () => { playing.delete(node); node.disconnect(); drained(); };
  const start = Math.max(cursor, ctx.currentTime + .045);
  node.start(start);
  cursor = start + buffer.duration;
}
function pcm(bytes) {
  if (!ctx || muted || !active || phase !== 'speaking') return;
  const view = new DataView(bytes);
  const buffer = ctx.createBuffer(1, bytes.byteLength / 2, 24000);
  const values = buffer.getChannelData(0);
  for (let i = 0; i < values.length; i++) values[i] = view.getInt16(2 * i, true) / 32768;
  queue(buffer);
}
function begin(command) {
  active = ++serial;
  serverDone = false;
  send({...command, quick: quick.checked, speak: !muted && ctx?.state === 'running'});
}
function update(message) {
  if (message.type === 'ready') {
    connected = true;
    $('connection').textContent = 'Local';
    $('dot').classList.add('active');
    setPhase('idle');
    return;
  }
  if (message.turn !== active || !active) return;
  switch (message.type) {
    case 'listening':
      if (pendingSample) {
        queue(pendingSample, true);
        setPhase('example');
      } else {
        setPhase('listening');
      }
      break;
    case 'partial':
    case 'final':
      if (!human) human = bubble(demoIndex !== null ? 'Sample voice' : 'You', true);
      human.textContent = message.text;
      if (message.type === 'final') {
        human.parentElement.classList.remove('partial');
        messages++;
        $('count').textContent = messages + (messages === 1 ? ' turn' : ' turns');
        releaseMic();
        setPhase('thinking');
      }
      scrollToLast();
      break;
    case 'phrase':
      if (!reply) {
        const origin = replySources.get(message.origin);
        reply = bubble(origin ? 'Cogito · ' + origin : 'Cogito', false);
      }
      reply.textContent += (reply.textContent ? ' ' : '') + message.text;
      setPhase('speaking');
      scrollToLast();
      break;
    case 'notice': notice(message.message); break;
    case 'error': fail(message.message); break;
    case 'done': serverDone = true; drained(); break;
  }
}

function connect() {
  stopTurn();
  const old = socket;
  if (old) { old.onmessage = old.onclose = null; old.close(); }
  connected = false;
  messages = serial = 0;
  $('messages').replaceChildren();
  $('intro').hidden = false;
  $('count').textContent = 'New session';
  $('dot').classList.remove('active');
  $('connection').textContent = 'Connecting';
  input.value = '';
  notice();
  setPhase('connecting');
  socket = new WebSocket('ws://' + location.host + '/ws');
  socket.binaryType = 'arraybuffer';
  socket.onmessage = ({data}) => typeof data === 'string' ? update(JSON.parse(data)) : pcm(data);
  socket.onclose = () => {
    connected = false;
    stopTurn();
    $('dot').classList.remove('active');
    $('connection').textContent = 'Offline';
  };
}
async function typed(text) {
  if (!connected || !text.trim()) return;
  stopTurn(); notice();
  const ticket = generation;
  input.value = '';
  setPhase('starting');
  if (!muted) {
    try { await audio(); }
    catch { if (ticket === generation) notice('Audio is unavailable. Showing text only.'); }
  }
  if (generation !== ticket) return;
  begin({type: 'text', text: text.trim()});
}
async function playDemo(index) {
  if (!connected) return;
  clearTimeout(timer);
  hands.checked = false;
  demoIndex = index;
  const ticket = ++generation;
  notice();
  setPhase('starting');
  try {
    await audio();
    const response = await fetch('/demo/' + index + '.wav');
    if (!response.ok) throw Error();
    const prompt = await ctx.decodeAudioData(await response.arrayBuffer());
    if (generation !== ticket) return;
    pendingSample = prompt;
    begin({type: 'demo', index});
  } catch { if (generation === ticket) fail('Could not play the example. Try a typed message.'); }
}
function finishMic() {
  releaseMic();
  if (phase === 'listening') {
    send({type: 'end'});
    setPhase('thinking');
  }
}
async function listen() {
  if (!connected || phase !== 'idle') return;
  clearTimeout(timer);
  const ticket = ++generation;
  notice();
  setPhase('starting');
  try {
    await audio();
    if (!loaded) {
      await ctx.audioWorklet.addModule('/capture.js');
      loaded = true;
    }
    if (ticket !== generation) return;
    const mic = await navigator.mediaDevices.getUserMedia({
      audio: {channelCount: 1, noiseSuppression: true, echoCancellation: true, autoGainControl: true}
    });
    if (ticket !== generation) { mic.getTracks().forEach(t => t.stop()); return; }
    stream = mic;
    source = ctx.createMediaStreamSource(mic);
    capture = new AudioWorkletNode(ctx, 'speech-input');
    capture.port.onmessage = ({data}) => {
      if (ticket !== generation || !active) return;
      if (data === null) return finishMic();
      if (socket.readyState !== WebSocket.OPEN || socket.bufferedAmount > 256000) {
        return fail('The local connection fell behind. Try again.');
      }
      const samples = new Int16Array(data);
      let sum = 0;
      for (const sample of samples) sum += sample * sample;
      level = Math.min(1, Math.sqrt(sum / samples.length) / 5500);
      socket.send(data);
    };
    capture.onprocessorerror = () => { if (ticket === generation) fail('Audio input stopped. Try typing.'); };
    mic.getAudioTracks()[0].onended = () => { if (ticket === generation) fail('Microphone disconnected.'); };
    begin({type: 'start', auto: true});
    source.connect(capture);
    capture.connect(ctx.destination);
  } catch {
    if (generation === ticket) fail('Microphone unavailable. Allow access in your browser or type instead.');
  }
}

talk.onclick = () => {
  if (phase === 'disconnected') connect();
  else if (phase === 'idle') listen();
  else if (phase === 'listening') {
    capture?.port.postMessage('finish');
    ending = setTimeout(finishMic, 120);
  } else stopTurn();
};
demo.onclick = () => playDemo(0);
$('composer').onsubmit = e => { e.preventDefault(); typed(input.value); };
for (const button of $('samples').children) button.onclick = () => typed(button.textContent);
input.oninput = () => { $('submit').disabled = !input.value.trim() || !connected; };
hands.onchange = () => {
  if (hands.checked && phase === 'idle') listen();
  else if (!hands.checked) {
    clearTimeout(timer);
    if (phase === 'listening' || phase === 'starting') stopTurn();
  }
};
$('mute').onclick = () => {
  muted = !muted;
  const label = muted ? 'Unmute replies' : 'Mute replies';
  $('mute').title = label;
  $('mute').setAttribute('aria-label', label);
  $('mute').querySelector('use').setAttribute('href', muted ? '#off' : '#on');
  if (muted && phase !== 'example') { silence(); drained(); }
};
$('resetChat').onclick = connect;
document.addEventListener('keydown', e => { if (e.key === 'Escape') stopTurn(); });
document.addEventListener('visibilitychange', () => {
  if (document.hidden && (stream || hands.checked || phase === 'starting')) stopTurn();
});
window.addEventListener('pagehide', () => { stopTurn(); socket?.close(); ctx?.close(); });

// Animated contours respond to live loudness. No motion is required for any control.
const canvas = $('aura'), pen = canvas.getContext('2d');
const reduce = matchMedia('(prefers-reduced-motion: reduce)');
let lastFrame = -100, energy = 0;
function draw(ms) {
  if (ms - lastFrame < 32 || document.hidden) return;
  lastFrame = ms;
  const ratio = Math.min(devicePixelRatio || 1, 2);
  const w = Math.round(canvas.clientWidth * ratio), h = Math.round(canvas.clientHeight * ratio);
  if (!w || !h || !pen) return;
  if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; }
  const t = reduce.matches ? 0 : ms / 1000;
  const intensity = phase === 'listening' ? level : ['speaking', 'example'].includes(phase) ? .55 : 0;
  energy += .12 * (intensity - energy);
  level *= .93;
  const r = Math.min(w, h) * (.34 + .02 * Math.sin(t * 1.4) + energy * .04);
  pen.setTransform(1,0,0,1,0,0);
  pen.clearRect(0,0,w,h);
  pen.setTransform(r,0,0,r,w * .5,h * .5);
  const glow = pen.createRadialGradient(0,0,.12,0,0,1.5);
  glow.addColorStop(0,'rgba(60,102,220,.24)');
  glow.addColorStop(.64,'rgba(71,154,242,.12)');
  glow.addColorStop(1,'rgba(53,110,197,0)');
  pen.fillStyle = glow;
  pen.fillRect(-1.6,-1.6,3.2,3.2);
  pen.globalCompositeOperation = 'lighter';
  for (let n = 0; n < 52; n++) {
    const v = n / 51;
    pen.beginPath();
    for (let k = 0; k <= 128; k++) {
      const a = Math.PI * k / 64;
      const size = .71 + .28 * v + (.11 + energy * .11) * Math.sin(3*a + 5*v + t*1.1)
        + .08*Math.cos(2*a - 4*v - t*.67) + .035*Math.sin(7*a + v*7 + t*1.6);
      const x = size*Math.cos(a), y = size*Math.sin(a);
      if (k) pen.lineTo(x,y); else pen.moveTo(x,y);
    }
    pen.strokeStyle = 'hsla(' + (164 + v*94) + ',85%,70%,' + (.15 + .13*v) + ')';
    pen.lineWidth = Math.max(1.1 * ratio / r, .006);
    pen.stroke();
  }
  pen.globalCompositeOperation = 'source-over';
}
function animate(ms) { draw(ms); if (!reduce.matches) requestAnimationFrame(animate); }
window.addEventListener('resize', () => draw(performance.now() + 40));
reduce.addEventListener('change', () => requestAnimationFrame(animate));
requestAnimationFrame(animate);
connect();
