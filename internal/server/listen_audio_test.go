package server

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/coordination"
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
