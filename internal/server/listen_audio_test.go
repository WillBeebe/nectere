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
	runJSHarness(t, "listen_audio", []string{"assets/js/01_listen.js"}, false, `
 const expected = `+string(codes)+`;
 const played = [], devices = [];
 window.document = {hidden:false};
 class Device {
   constructor() { devices.push(this); this.state = 'suspended'; }
   async resume() { this.state = 'running'; }
   async close() { this.state = 'closed'; }
   createGain() {
     this.gain = {setTargetAtTime(value) { this.value = value; }};
     return {gain:this.gain, connect() {}};
   }
   createBuffer(n, length, sampleRate) {
     assert(n === 2 && sampleRate === 32000, 'stereo score format');
     const channels = [new Float32Array(length), new Float32Array(length)];
     return {getChannelData:i => channels[i]};
   }
   createBufferSource() {
     return {
       connect(){}, disconnect(){}, stop(){this.stopped = true;},
       start(){played.push(this);}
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
 runPromise((async () => {
   audio.cue('running', 'a');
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
   const count = played.length;
   audio.setVolume(0);
   audio.cue('completed', 'a');
   audio.setVolume(2);
   assert(devices[0].gain.value === 1, 'volume clamped');
   document.hidden = true;
   audio.cue('completed', 'b');
   document.hidden = false;
   audio.disable();
   audio.cue('running', 'a');
   assert(devices[0].state === 'closed' && devices.length === 1 && played.length === count, 'muted, hidden and disabled are silent');
   const pending = audio.enable();
   audio.disable();
   assert(!await pending, 'a late resume cannot re-enable listening');
   window.AudioContext = null;
   assert(!await audio.enable(), 'hosts without Web Audio can still replay');
 })());
 `)
}
