package server

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
)

func TestListenAudio(t *testing.T) {
	// Public coordination verbs on the board. Look up the actual v1 wire
	// tokens instead of duplicating the dashboard's numeric table here.
	verbs := strings.Fields(`task_dispatch task_cancel work_report witness_review
		board_post task_create task_claim task_resolve task_mutate
		accord_open accord_propose accord_vote accord_resolve blackboard_put`)
	want := make(map[string]coordination.Operation)
	for _, verb := range verbs {
		code, ok := coordination.Lookup(verb)
		if !ok {
			t.Fatalf("unknown coordination verb %q", verb)
		}
		want[verb] = code
	}
	codes, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	runJSHarness(t, "listen_audio", []string{"assets/js/01_symphony.js", "assets/js/01_listen.js"}, false, `
 const expected = `+string(codes)+`;
 const played = [], devices = [];
 window.document = {hidden:false};
 class Device {
   constructor() { devices.push(this); this.state = 'suspended'; this.currentTime = 0; }
   async resume() { this.state = 'running'; }
   async close() { this.state = 'closed'; }
   createGain() {
     this.gain = {setTargetAtTime(value) { this.value = value; }};
     return {gain:this.gain, connect() {}};
   }
   createDynamicsCompressor() {
     return {threshold:{}, knee:{}, attack:{}, connect(){}, disconnect(){}};
   }
   createBuffer(n, length, sampleRate) {
     assert(n === 2 && sampleRate === 32000, 'stereo score format');
     const channels = [new Float32Array(length), new Float32Array(length)];
     return {getChannelData:i => channels[i]};
   }
   createBufferSource() {
     return {
       connect(){}, disconnect(){}, stop(){this.stopped = true;},
       playbackRate:{value:1}, start(at,offset){this.at=at;this.offset=offset;played.push(this);}
     };
   }
 }
 window.AudioContext = Device;
 `, `
 const audio = window.__nectere.listenAudio;
 assert(Object.keys(audio.opCodes).length === Object.keys(expected).length, 'only board operations');
 for (const [op, id] of Object.entries(expected)) {
   assert(audio.opCodes[op] === id, 'wire token for ' + op);
 }
 function frequency(channel, beat) {
   // Estimate the sustained pitch from rising zero crossings after attack.
   const start = beat * 2880, crossings = [];
   for (let i = start + 640; i < start + 2560; i++) {
     if (channel[i - 1] < 0 && channel[i] >= 0) crossings.push(i);
   }
   return (crossings.length - 1) * 32000 / (crossings[crossings.length - 1] - crossings[0]);
 }
 // FNV-1a of the interleaved signed 16-bit LE samples. The expected values
 // below come from wire/score.WriteTokens at fari 7164515, WAV header removed.
 function fingerprint(buffer) {
   const l = buffer.getChannelData(0), r = buffer.getChannelData(1);
   let h = 0x811c9dc5;
   for (let i = 0; i < l.length; i++) {
     for (const v of [l[i], r[i]]) {
       const pcm = v * 32768;
       assert(Number.isInteger(pcm), 'exact PCM samples');
       h = Math.imul(h ^ (pcm & 255), 16777619);
       h = Math.imul(h ^ ((pcm >>> 8) & 255), 16777619);
     }
   }
   return h >>> 0;
 }
 runPromise((async () => {
   audio.cue('running', 'a');
   audio.speak([1]);
   assert(devices.length === 0, 'live data alone never opens audio');
   assert(await audio.enable(), 'explicit enable');
   assert(devices[0].gain.value === 0.5, 'default volume');
   audio.cue('fari', 'a', 'task_claim');
   const clip = played[0].buffer;
   const left = clip.getChannelData(0), right = clip.getChannelData(1);
   assert(Math.abs(frequency(left, 0) - 130.813) < 1 && Math.abs(frequency(right, 0) - 130.813) < 1, 'leading 00 sounds C3 twice');
   assert(Math.abs(frequency(left, 1) - 195.998) < 3 && Math.abs(frequency(right, 1) - 246.942) < 3, 'claim token 0x0046 sounds G3 and B3');
   audio.cue('fari', 'b', 'task_claim');
   assert(played.length === 1, 'same overlapping operation plays once');
   for (let i = 0; i < 200; i++) audio.cue('completed', 'worker' + i);
   assert(played.length === 3, 'bounded burst');
   audio.stop();
   assert(played.every(p => p.stopped), 'stop silences all voices');
   const motifs = new Set();
   for (const kind of ['running','completed','failed','blocked','waiting','skipped','cancelled','fari']) {
     audio.cue(kind, 'a', 'unknown');
     const voice = played[played.length - 1];
     const samples = voice.buffer.getChannelData(0);
     motifs.add([samples[240], samples[3100], samples[6000]].join());
     voice.onended();
   }
   assert(motifs.size === 8, 'distinct status motifs and generic Fari fallback');
   played.length = 0;
   assert(audio.tokenMs() === 8 && audio.tokenMs(0.25) === 32 && audio.tokenMs(300) === 2, 'wire timing and speed bounds');
   audio.speak([0x0123,0x4567,0x89ab,0xcdef,0xff00,0,1]);
   audio.speak([0x0046]);
   audio.speak([0x0046]);
   assert(fingerprint(played[0].buffer) === 0x07b00582, 'all sixteen symbols match upstream samples in both channels');
   assert(played.length === 3 && played.slice(1).every(v => fingerprint(v.buffer) === 0x297a75a1),
     'claim plays in full twice, with no deduplication');
   const claim = played[1].buffer;
   assert(Math.abs(audio.pending() - 72) < 1e-5, 'all nine tokens queued');
   audio.stop();
   assert(played.every(p => p.stopped) && !audio.pending(), 'stop cancels scheduled speech');
   played.length = 0;
   for (const invalid of [[],[0,65536],[-1],[1.5],[NaN],['1']]) audio.speak(invalid);
   assert(!played.length && !audio.pending(), 'invalid streams never sound as other tokens');
   const stream = new Uint16Array(4096);
   audio.speak(stream, 4);
   audio.speak(stream, 4);
   audio.speak([0xffff,0x1234], 1);
   audio.speak([0x1234], 1);
   assert(played.length <= 3 && audio.pending() === 8192*2 + 3*8, 'bounded lookahead includes queued frames');
   let sounded = 0;
   while (played.length) {
     const v = played.shift(), length = v.buffer.getChannelData(0).length / 256;
     assert(Math.abs(v.at - devices[0].currentTime) < 1e-5 && length <= 64, 'small contiguous audio buffers');
     if (sounded < 8192) assert(v.playbackRate.value === 4, 'speed retained across chunks');
     else assert(fingerprint(v.buffer) === 0x511f56c5 && v.playbackRate.value === 1, 'small frames join in order after long streams');
     devices[0].currentTime += length * audio.tokenMs(v.playbackRate.value) / 1000;
     sounded += length;
     v.onended();
   }
   assert(sounded === 8195 && audio.pending() < 1e-5, 'every queued token sounded');
   audio.speak(new Uint16Array(65536));
   assert(played.length <= 3 && Math.abs(audio.pending() - 524288) < 1e-5, 'maximum frame renders incrementally');
   const count = played.length;
   audio.setVolume(0);
   assert(played.every(p => p.stopped) && !audio.pending(), 'mute clears future speech');
   audio.cue('completed', 'a');
   audio.speak([1]);
   audio.setVolume(2);
   assert(devices[0].gain.value === 1, 'volume clamped');
   document.hidden = true;
   audio.cue('completed', 'b');
   audio.speak([1]);
   document.hidden = false;
   assert(played.length === count, 'muted or hidden audio is silent');
   played.length=0;
   let timer;
   globalThis.setTimeout=(fn,ms)=>timer={fn(){timer=null;fn()},ms};
   globalThis.clearTimeout=id=>{if(timer===id)timer=null};
   const ctx=devices[0];
   const near=(a,b)=>Math.abs(a-b)<1e-6;
   const note=(at,n=1)=>({at,tokens:new Uint16Array(n).fill(0x46),role:'reader'});
   const clock=audio.timeline([note(0),note(4200),note(6000,0)],2);
   assert(played.length===1 && fingerprint(played[0].buffer)===0x297a75a1 &&
     played[0].playbackRate.value===2 && clock.duration()===6000, 'one exact token, no PCM for a six-second pause');
   const start=played[0].at;
   ctx.currentTime=start+1;
   assert(near(clock.position(),2000), 'cursor advances during silence at recorded speed');
   ctx.currentTime=start+2.03;
   timer.fn();
   assert(played.length===2 && near(played[1].at,start+2.1), 'device clock preserves delivery time across pauses');
   clock.append([note(6200)]);
   assert(clock.duration()===6208 && !!timer,'live append reserves a later onset');
   const stale=timer.fn;
   audio.stop();
   clock.append([note(6500)]);
   stale();
   assert(played.length===2 && !timer && played.every(v=>v.stopped), 'lock fences stale timers and appends');

   played.length=0;
   const live=audio.timeline([],1,-350);
   live.append([note(0),note(0),note(41)]);
   assert(!played.length && live.position()===-350 && live.duration()===49, 'live pre-roll waits for the recorded origin');
   const origin=ctx.currentTime+.38;
   ctx.currentTime=origin-.05;
   timer.fn();
   assert(played.length===1 && near(played[0].at,origin) && !timer, 'single scheduled mix, no idle timer after last onset');
   live.append([{at:9000}]);
   assert(live.duration()===9000 && played.length===1 && !timer, 'a trailing delivery without tokens extends the recording silently');
   for(let i=0;i<2;i++){
     const pcm=played[0].buffer.getChannelData(i), unit=claim.getChannelData(i);
     assert(pcm.length===49*32 && unit.every((v,j)=>pcm[j]===v*2 && pcm[j+41*32]===v),
       'tied starts mix, later onset is sample accurate');
     assert(pcm.slice(256,41*32).every(v=>!v), 'no filler between notes');
   }
   played.length=0;
   const seek=audio.timeline([note(0,4096)],.25,524);
   assert(played.length===1 && played[0].buffer.getChannelData(0).length===64*256 &&
     near(played[0].offset,.012) && seek.duration()===32768, 'bounded seek within an active block at quarter speed');
   document.hidden=true;
   timer.fn();
   assert(!timer && played[0].stopped, 'hidden page releases future private sound');
   document.hidden=false;

   played.length=0;
   audio.setMode('symphony');
   const orchestra=window.__nectere.symphony, render=orchestra.phrase, roles=[];
   orchestra.phrase=(...args)=>{roles.push(args[4]); return render(...args);};
   const part=(at,role)=>({...note(at),role});
   const overlap=audio.timeline([part(0,'ada'),part(3000,'reader')]);
   const epoch=played[0].at;
   overlap.append([part(500,'gateway'),part(3000,'calculator')]);
   ctx.currentTime=epoch+.43;
   timer.fn();
   assert(roles.join()==='ada,gateway' && near(played[1].at,epoch+.5),
     'an earlier reply from a later batch plays before the pending gateway, without replaying the consumed prefix');
   ctx.currentTime=epoch+2.93;
   timer.fn();
   assert(roles.join()==='ada,gateway,reader,calculator' && near(played[2].at,epoch+3) && !timer,
     'tied deliveries across batches retain arrival order');
   orchestra.phrase=render;
   played.length=0;
   const score=audio.timeline([note(0),note(6000)],2,6120);
   const phrase=window.__nectere.symphony.phrase(ctx,note(0).tokens,.12,1,'reader');
   assert(played.length===1 && score.duration()===6240 && near(played[0].offset,.060) &&
     played[0].playbackRate.value===1 && phrase.getChannelData(0).every((v,j)=>played[0].buffer.getChannelData(0)[j]===v),
     'orchestral seek skips expired phrases, honors role and original bar, and retains pitch');
   audio.setMode('classic');
   assert(played[0].stopped,'changing style releases timed voices');
   audio.disable();
   audio.cue('running', 'a');
   audio.speak([1]);
   assert(devices[0].state === 'closed' && devices.length === 1 && played.length === 1, 'disabled audio stays silent');
   const pending = audio.enable();
   audio.disable();
   assert(!await pending, 'a late resume cannot re-enable listening');
   window.AudioContext = null;
   assert(!await audio.enable(), 'hosts without Web Audio can still replay');
 })());
 `)
}

func TestListenAudioOptimizationsAndWorklet(t *testing.T) {
	runJSHarness(t, "listen_audio_opts", []string{"assets/js/01_symphony.js", "assets/js/01_listen.js"}, false, `
 const played = [], buffers = [], compressors = [], devices = [], listeners = {};
 let occluded = false, timer = null;
 window.document = {
   hidden: false,
   addEventListener(ev, fn) { (listeners[ev] ||= []).push(fn); },
 };
 window.addEventListener = (ev, fn) => { (listeners[ev] ||= []).push(fn); };
 window.setTimeout = (fn, ms) => (timer = { fn() { timer = null; fn(); }, ms });
 window.clearTimeout = (id) => { if (timer === id) timer = null; };
 window.__nectere = { api: { isHostOccluded: () => occluded } };
 class Device {
   constructor() {
     devices.push(this);
     this.state = 'suspended';
     this.currentTime = 0;
     this.destination = { kind: 'dest' };
   }
   async resume() { this.state = 'running'; }
   async close() { this.state = 'closed'; }
   createGain() {
     this.gainNode = { gain: { value: 0, setTargetAtTime(v) { this.value = v; } }, connect() {}, disconnect() {} };
     return this.gainNode;
   }
   createDynamicsCompressor() {
     const c = { threshold: {}, knee: {}, attack: {}, connectedTo: null, disconnected: 0,
       connect(dst) { this.connectedTo = dst; }, disconnect() { this.disconnected++; } };
     compressors.push(c);
     return c;
   }
   createBuffer(n, length, sampleRate) {
     assert(n === 2 && sampleRate === 32000, 'stereo 32kHz');
     const ch = [new Float32Array(length), new Float32Array(length)];
     const buf = { length, getChannelData: i => ch[i] };
     buffers.push(buf);
     return buf;
   }
   createBufferSource() {
     const v = {
       buffer: null, disconnected: 0, stopped: false, connectedTo: null,
       playbackRate: { value: 1 },
       connect(dst) { this.connectedTo = dst; },
       disconnect() { this.disconnected++; },
       stop() { this.stopped = true; },
       start(at, offset) { this.at = at; this.offset = offset; played.push(this); },
     };
     return v;
   }
 }
 window.AudioContext = Device;
 `, `
 const audio = window.__nectere.listenAudio;
 const sym = window.__nectere.symphony;
 runPromise((async () => {
   assert(typeof sym.phraseInto === 'function' && typeof sym.reverb === 'function', 'phraseInto & reverb exported');
   assert(await audio.enable(), 'enable');
   const ctx = devices[0];

   // 1. Shared lazy DynamicsCompressor + voice.disconnect() / voice.buffer=null on cue onended.
   assert(compressors.length === 0, 'compressor is lazy');
   audio.cue('running', 'a');
   assert(compressors.length === 1 && played[0].connectedTo === compressors[0], 'cue routes through shared compressor');
   const cueVoice = played[0];
   cueVoice.onended();
   assert(cueVoice.disconnected === 1 && cueVoice.buffer === null, 'cue onended disconnects and clears buffer');

   // 2. Bounded clips LRU cache (<=16 classic, <=4 symphony) + clear on stop/hidden/occluded.
   audio.stop();
   buffers.length = 0;
   const verbs = Object.keys(audio.opCodes); // 14 ops + 3 status = 17 distinct keys (>16)
   for (let i = 0; i < verbs.length; i++) {
     audio.cue('fari', 'x', verbs[i]);
     played.at(-1).onended();
   }
   audio.cue('completed', 'a'); played.at(-1).onended();
   audio.cue('failed', 'a'); played.at(-1).onended();
   audio.cue('blocked', 'a'); played.at(-1).onended();
   const after17 = buffers.length;
   assert(after17 === verbs.length + 3 && after17 === 17, '17 unique classic cues synthesized, got ' + after17);
   // Re-playing most recent cue hits cache (no new buffer).
   audio.cue('failed', 'a'); played.at(-1).onended();
   assert(buffers.length === after17, 'recent classic cue hits LRU cache');
   // Re-playing oldest evicted cue misses cache (new buffer).
   audio.cue('fari', 'x', verbs[0]); played.at(-1).onended();
   assert(buffers.length === after17 + 1, 'oldest classic cue evicted past 16');
   // stop() clears clips.
   audio.stop();
   const afterStop = buffers.length;
   audio.cue('failed', 'a'); played.at(-1).onended();
   assert(buffers.length === afterStop + 1, 'stop evicts clip cache');
   // Occlusion clears clips & silences.
   occluded = true;
   for (const fn of listeners['nectere:host-visibility'] || []) fn();
   audio.cue('failed', 'a');
   assert(buffers.length === afterStop + 1, 'occluded suppresses cue');
   occluded = false;
   audio.cue('failed', 'a'); played.at(-1).onended();
   assert(buffers.length === afterStop + 2, 'occlusion evicted clip cache');

   // Symphony clips cap <=4.
   audio.setMode('symphony');
   buffers.length = 0;
   for (const kind of ['running', 'completed', 'failed', 'blocked', 'waiting']) {
     audio.cue(kind, 'a'); played.at(-1).onended();
   }
   assert(buffers.length === 5, '5 symphony cues synthesized');
   audio.cue('waiting', 'a'); played.at(-1).onended();
   assert(buffers.length === 5, 'recent symphony cue cached');
   audio.cue('running', 'a'); played.at(-1).onended();
   assert(buffers.length === 6, 'oldest symphony cue evicted past 4');
   // Hidden clears symphony clips.
   window.document.hidden = true;
   audio.cue('waiting', 'a');
   window.document.hidden = false;
   audio.cue('waiting', 'a'); played.at(-1).onended();
   assert(buffers.length === 7, 'hidden evicted symphony clip cache');

   // 3. 12 concurrent Symphony voices: capped at 4, zero temp AudioBuffers (only 1 mix), 1/sqrt(4)=0.5 scaling.
   audio.stop();
   buffers.length = 0;
   played.length = 0;
   const roles = ['ada', 'gateway', 'reader', 'calculator'];
   const entries = Array.from({ length: 12 }, (_, i) => ({
     at: 0, tokens: new Uint16Array([0x0046 + i]), role: roles[i % 4],
   }));
   audio.timeline(entries, 1, 0);
   assert(played.length === 1 && buffers.length === 1, '12 concurrent symphony voices -> single mix AudioBuffer (zero temps)');
   assert(compressors.length === 1 && played[0].connectedTo === compressors[0], 'timeline reuses shared compressor');
   const mixBuf = played[0].buffer;
   const refL = new Float32Array(mixBuf.length), refR = new Float32Array(mixBuf.length);
   for (let i = 0; i < 4; i++) {
     sym.phraseInto(refL, refR, 0, entries[i].tokens, 0.24, i, entries[i].role, undefined, true, 0.5);
   }
   sym.reverb(refL, refR, 0, mixBuf.length);
   const gotL = mixBuf.getChannelData(0), gotR = mixBuf.getChannelData(1);
   let maxDiff = 0;
   for (let i = 0; i < mixBuf.length; i++) {
     const d = Math.abs(gotL[i] - refL[i]) + Math.abs(gotR[i] - refR[i]);
     if (d > maxDiff) maxDiff = d;
   }
   assert(maxDiff < 1e-6, 'capped 4-voice symphony mix matches phraseInto*0.5 + single reverb (diff=' + maxDiff + ')');
   // onended clears timeline voice buffer and disconnects.
   const tlVoice = played[0];
   tlVoice.onended();
   assert(tlVoice.disconnected === 1 && tlVoice.buffer === null, 'timeline onended disconnects & clears buffer');

   // 4. 12 concurrent Classic voices: capped at 8 with 1/sqrt(8) scaling.
   audio.setMode('classic');
   buffers.length = 0;
   played.length = 0;
   audio.speak([0x0046]);
   const unitL = played[0].buffer.getChannelData(0).slice();
   const spVoice = played[0];
   audio.stop();
   assert(spVoice.stopped && spVoice.disconnected === 1 && spVoice.buffer === null, 'stop disconnects & clears speak buffer');
   buffers.length = 0;
   played.length = 0;
   const cEntries = Array.from({ length: 12 }, () => ({ at: 0, tokens: new Uint16Array([0x0046]), role: 'ada' }));
   audio.timeline(cEntries, 1, 0);
   assert(played.length === 1 && buffers.length === 1, '12 classic voices -> 1 mix buffer');
   const cL = played[0].buffer.getChannelData(0);
   const expectedScale = 8 / Math.sqrt(8);
   let cDiff = 0;
   for (let i = 0; i < unitL.length; i++) {
     const d = Math.abs(cL[i] - unitL[i] * expectedScale);
     if (d > cDiff) cDiff = d;
   }
   assert(cDiff < 1e-5, '12 classic voices capped at 8 with 1/sqrt(8) gain scaling (diff=' + cDiff + ')');

   // 5. orchestrate() lookahead cap (<=6 sources, <=0.9s) and voice release on onended.
   audio.setMode('symphony');
   played.length = 0;
   audio.speak(new Uint16Array(4096), 1, 'ada');
   assert(played.length <= 6 && played.length >= 1, 'orchestrate lookahead bounded <=6');
   const ov = played[0];
   ov.onended();
   assert(ov.disconnected === 1 && ov.buffer === null, 'orchestrate onended disconnects & clears buffer');

   // 6. Pathological gap clamping & expired burst skipping.
   audio.stop();
   played.length = 0;
   buffers.length = 0;
   const huge = [{ at: 0, tokens: new Uint16Array(2000), role: 'ada' }, { at: 90000, tokens: new Uint16Array(4), role: 'ada' }];
   audio.timeline(huge, 0.25, 0);
   assert(buffers.every(b => b.length <= 32000 * 4), 'mix buffer clamped <= 4s (128k samples)');
   audio.disable();
   assert(compressors[0].disconnected === 1, 'disable disconnects shared compressor');

   // 7. AudioWorklet progressive enhancement: fresh copy transfer (f.tokens NOT detached), fallback on reject, disable mid-addModule.
   const posted = [], transfersSeen = [];
   let addModuleCalls = 0, rejectModule = false, resolveModule = null;
   window.AudioContext = class extends Device {
     constructor() {
       super();
       this.audioWorklet = {
         addModule(url) {
           addModuleCalls++;
           assert(url === '/fari-audio-worklet.js', 'loads /fari-audio-worklet.js');
           if (rejectModule) return Promise.reject(new Error('csp'));
           if (resolveModule === 'defer') return new Promise(r => { resolveModule = r; });
           return Promise.resolve();
         },
       };
     }
   };
   const workletNodes = [];
   window.AudioWorkletNode = class {
     constructor(c, name, opts) {
       assert(name === 'fari-synth' && opts.outputChannelCount[0] === 2, 'fari-synth stereo worklet');
       this.port = {
         onmessage: null,
         postMessage(msg, xfer) { posted.push(msg); if (xfer) transfersSeen.push(xfer); },
       };
       this.connectedTo = null;
       this.disconnected = 0;
       workletNodes.push(this);
     }
     connect(dst) { this.connectedTo = dst; }
     disconnect() { this.disconnected++; }
   };
   // 7a. Reject addModule -> clean fallback to AudioBufferSourceNode.
   rejectModule = true;
   assert(await audio.enable(), 'enable succeeds on addModule rejection');
   assert(workletNodes.length === 0, 'no worklet node on rejection');
   audio.setMode('classic');
   played.length = 0;
   audio.speak([0x0046]);
   assert(played.length === 1, 'fallback AudioBufferSourceNode active after rejection');
   audio.disable();

   // 7b. Disable while addModule is pending -> returns false and never attaches node.
   rejectModule = false;
   resolveModule = 'defer';
   const pEnable = audio.enable();
   await Promise.resolve();
   audio.disable();
   resolveModule();
   assert(!await pEnable && workletNodes.length === 0, 'disable mid-addModule cancels cleanly without orphan node');

   // 7c. Success + concurrent enable deduplication + f.tokens non-detachment.
   resolveModule = null;
   const beforeCalls = addModuleCalls;
   const [e1, e2] = await Promise.all([audio.enable(), audio.enable()]);
   assert(e1 && e2 && addModuleCalls === beforeCalls + 1 && workletNodes.length === 1, 'concurrent enable deduplicates addModule');
   const callerTokens = new Uint16Array([0x0123, 0x4567, 0x89ab]);
   posted.length = 0;
   transfersSeen.length = 0;
   played.length = 0;
   audio.speak(callerTokens, 1, 'ada');
   assert(played.length === 0 && posted.length === 1 && posted[0].type === 'speak', 'speak routed to worklet');
   assert(transfersSeen.length === 1 && transfersSeen[0][0] !== callerTokens.buffer, 'speak transfers fresh copy, not caller buffer');
   assert(callerTokens.byteLength === 6 && callerTokens[0] === 0x0123, 'caller f.tokens remains intact');
   assert(audio.pending() > 0, 'pending reflects worklet speak');
   // Timeline also transfers fresh copy.
   const tlTokens = new Uint16Array([0x0046, 0x0047]);
   transfersSeen.length = 0;
   audio.setMode('symphony');
   audio.timeline([{ at: 0, tokens: tlTokens, role: 'reader' }], 1, 0);
   assert(transfersSeen.length === 1 && transfersSeen[0][0] !== tlTokens.buffer, 'timeline transfers fresh copy');
   assert(tlTokens.byteLength === 4 && tlTokens[1] === 0x0047, 'timeline caller f.tokens not detached');
   audio.disable();
   assert(workletNodes[0].disconnected === 1 && posted.some(m => m.type === 'dispose'), 'disable disposes worklet node');
 })());
 `)
}

func TestListenFariAudioWorkletProcessor(t *testing.T) {
	runJSHarness(t, "fari_audio_worklet", []string{"assets/fari-audio-worklet.js"}, false, `
 const registered = {};
 globalThis.sampleRate = 48000;
 globalThis.currentFrame = 0;
 globalThis.AudioWorkletProcessor = class {
   constructor() {
     this.sent = [];
     this.port = { onmessage: null, postMessage: (m) => this.sent.push(m) };
   }
 };
 globalThis.registerProcessor = (name, cls) => { registered[name] = cls; };
 `, `
 assert(typeof registered['fari-synth'] === 'function', 'registers fari-synth processor');
 const proc = new registered['fari-synth']();
 const render = (quanta = 8) => {
   let peak = 0;
   for (let q = 0; q < quanta; q++) {
     const out = [[new Float32Array(128), new Float32Array(128)]];
     const alive = proc.process([], out);
     assert(alive === true, 'processor stays alive');
     for (let i = 0; i < 128; i++) {
       const a = Math.abs(out[0][0][i]), b = Math.abs(out[0][1][i]);
       assert(Number.isFinite(a) && Number.isFinite(b), 'finite output');
       if (a > peak) peak = a;
       if (b > peak) peak = b;
     }
     globalThis.currentFrame += 128;
   }
   return peak;
 };
 // Classic 32kHz -> 48kHz resampling.
 proc.port.onmessage({ data: { type: 'speak', seq: 1, mode: 'classic', tokens: new Uint16Array([0x0123, 0x4567]), pace: 1, ms: 8, role: '' } });
 assert(render(8) > 0.01, 'classic worklet produces audible stereo output at 48kHz');
 // Pause outputs silence.
 proc.port.onmessage({ data: { type: 'pause' } });
 assert(render(4) === 0, 'paused worklet outputs silence');
 // Stop clears state & emits queuedMs=0.
 proc.port.onmessage({ data: { type: 'stop', seq: 2 } });
 assert(proc.sent.at(-1).queuedMs === 0 && proc.sent.at(-1).active === false, 'stop reports idle');
 assert(render(2) === 0, 'stopped worklet is silent');
 // Symphony timeline with 12 concurrent voices bounded to preallocated pool.
 proc.port.onmessage({ data: { type: 'timelineStart', seq: 3, tlId: 1, startSec: globalThis.currentFrame / 48000, fromMs: 0, pace: 1 } });
 const items = Array.from({ length: 12 }, (_, i) => ({
   tokens: new Uint16Array([0x0046 + i]), startSec: globalThis.currentFrame / 48000, offsetSec: 0, ms: 240, bar: i, role: 'ada',
 }));
 proc.port.onmessage({ data: { type: 'timelineBatch', seq: 3, tlId: 1, mode: 'symphony', pace: 1, items } });
 assert(proc.notePool.length === 48 && proc.classicPool.length === 8, 'preallocated pools stay fixed size');
 assert(render(16) > 0.001, 'symphony worklet produces audible stereo output');
 // Volume mute stops output.
 proc.port.onmessage({ data: { type: 'volume', gain: 0, applyGain: true } });
 assert(render(2) === 0, 'mute silences worklet');
 // Dispose terminates processor cleanly.
 proc.port.onmessage({ data: { type: 'dispose', seq: 4 } });
 assert(proc.process([], [[new Float32Array(128), new Float32Array(128)]]) === false, 'dispose returns false');
 `)
}
