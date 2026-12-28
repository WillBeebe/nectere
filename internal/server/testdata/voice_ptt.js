// Exercise the actual voice dock handlers without a microphone or speech service.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const { Blob } = require('node:buffer');
const source = fs.readFileSync('assets/voice.js', 'utf8');
const boot = source.lastIndexOf('  initFariHUD();');
assert(boot > 0);

function dock() {
  const events = {}, uploads = [], frames = [];
  const track = {readyState: 'live', stop() { this.readyState = 'ended'; }};
  const stream = {getAudioTracks: () => [track], getTracks: () => [track]};
  let grant, opens = 0, recorder, speech;
  const permission = new Promise(resolve => { grant = () => resolve(stream); });
  const button = {
    style: {}, classList: {add() {}, remove() {}},
    addEventListener(name, fn) { events[name] = fn; },
  };
  const ctx = {
    document: {getElementById(id) {
      return id === 'btn-ptt' ? button : {value: '', style: {}, addEventListener() {}};
    }},
    window: {
      addEventListener(name, fn) { events[name] = fn; },
      AudioContext: class {
        createMediaStreamSource() { return {connect() {}}; }
        createAnalyser() { return {getByteTimeDomainData: buf => buf.fill(128)}; }
      },
      SpeechRecognition: class {
        start(input) { this.input = input; speech = this; }
        stop() {}
      },
    },
    navigator: {mediaDevices: {getUserMedia() { opens++; return permission; }}},
    MediaRecorder: class {
      constructor(input) { this.input = input; }
      start() { recorder = this; }
      stop() { setImmediate(() => this.onstop()); }
      chunk(value) { this.ondataavailable({data: new Blob([value.repeat(400)])}); }
    },
    Blob, performance, setTimeout: () => 1, clearTimeout() {},
    requestAnimationFrame() { return 1; }, cancelAnimationFrame() {},
    send(kind, text) { frames.push([kind, text]); },
    async upload(blob, kind) { uploads.push([kind, await blob.text()]); },
  };
  vm.runInNewContext(source.slice(0, boot) + `
    state.swarmId = 'demo';
    renderGraph = () => {};
    sendVoiceFrame = send;
    uploadAudioBlob = upload;
  })();`, ctx);
  const space = {code:'Space', preventDefault() {}};
  return {
    events, track, grant, stream, button, uploads, frames,
    down: () => events.keydown(space), up: () => events.keyup(space),
    get opens() { return opens; }, get recorder() { return recorder; },
    get speech() { return speech; },
  };
}

const flush = () => new Promise(resolve => setImmediate(resolve));
(async () => {
  const d = dock();
  d.events.pointerdown({isPrimary:true, button:0});
  assert.equal(d.opens, 1);
  assert.match(d.button.textContent, /Opening/);
  d.grant();
  await flush();
  assert.equal(d.recorder.input, d.stream);
  assert.equal(d.speech.input, d.track);
  d.events.click({detail:1});
  assert.match(d.button.textContent, /Listening/);
  d.recorder.chunk('a');
  const late = d.speech;
  late.onerror({error:'network'});
  d.recorder.chunk('b');
  late.onresult({results:[[{transcript:'suffix only'}]]});
  d.events.pointerdown({isPrimary:true, button:0});
  d.events.click({detail:1});

  // Start again before the previous recorder's asynchronous stop event.
  d.down();
  await flush();
  assert.equal(d.opens, 1);
  assert.deepEqual(d.uploads, ['part','end'].map(kind => [kind, 'a'.repeat(400)+'b'.repeat(400)]));
  assert.deepEqual(d.frames, []);
  d.speech.onaudiostart();
  d.recorder.chunk('c');
  d.recorder.chunk('d');
  d.speech.onresult({results:[[{transcript:'add security scan after'}]]});
  d.up();
  await flush();
  assert.deepEqual(d.frames, [['part','add security scan after']]);
  const final = Object.assign([{transcript:'add security scan after release'}], {isFinal:true});
  d.speech.onresult({results:[final]});
  d.speech.onend();
  assert.deepEqual(d.frames, [['part','add security scan after'],['end','add security scan after release']]);
  assert.equal(d.uploads.length, 2);

  // An interim result by itself must not trigger a commit at end of speech.
  d.down();
  await flush();
  d.recorder.chunk('e');
  d.speech.onresult({results:[[{transcript:'cancel release'}]]});
  d.up();
  d.speech.onend();
  await flush();
  assert.deepEqual(d.uploads.at(-1), ['end','e'.repeat(400)]);
  assert.equal(d.frames.filter(([kind]) => kind === 'end').length, 1);

  const quick = dock();
  quick.down();
  quick.up();
  quick.grant();
  await flush();
  assert.equal(quick.track.readyState, 'ended');
  assert.equal(quick.recorder, undefined);
  assert.equal(quick.speech, undefined);
})().catch(e => { console.error(e); process.exitCode = 1; });
