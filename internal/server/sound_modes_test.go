package server

import "testing"

func TestListenSoundModes(t *testing.T) {
	runJSHarness(t, "sound-modes", []string{
		"assets/js/01_handoffs.js", "assets/js/01_narration.js",
		"assets/js/01_symphony.js", "assets/js/01_listen.js",
	}, false, `
const clips = [], spoken = [], captions = [], words = [];
let cancels = 0, timer, device;
window.document = {hidden:false};
window.setTimeout = fn => timer = fn;
window.clearTimeout = () => timer = null;
window.AudioContext = class {
  constructor(){device=this;this.state='running';this.currentTime=0}
  async close(){this.state='closed'}
  createGain(){return {gain:{setTargetAtTime(){}},connect(){}}}
  createBuffer(n,length,hz){
    assert(n===2 && hz===32000,'stereo score');
    const pcm=[new Float32Array(length),new Float32Array(length)];
    return {getChannelData:i=>pcm[i]};
  }
  createBufferSource(){
    return {connect(){},disconnect(){},stop(){this.stopped=true},start(at){this.at=at;clips.push(this)}};
  }
};
const remote={lang:'en-US',localService:false,default:true};
const local={lang:'en-US',localService:true};
let voices=[remote,{lang:'fr',localService:true},local], getVoicesCalls=0;
window.speechSynthesis={getVoices:()=>{getVoicesCalls++;return voices},speak:u=>spoken.push(u),cancel(){cancels++}};
window.SpeechSynthesisUtterance=class {constructor(text){this.text=text}};
window.__nectere={soundPicker:{caption:(...args)=>captions.push(args),word:(...args)=>words.push(args)}};
`, `
runPromise((async()=>{
  const audio=window.__nectere.listenAudio;
  assert(audio.mode()==='classic','default');
  audio.setMode('symphony');
  audio.speak([1]);
  assert(!device && !clips.length,'style cannot activate sound');
  assert(await audio.enable(),'user gesture');
  function play(seq,role){
    audio.stop();
    audio.speak(seq,1,role);
    return clips.at(-1).buffer;
  }
  const seq=Uint16Array.from({length:64},(_,i)=>i);
  const first=play(seq,'ada'), left=first.getChannelData(0), right=first.getChannelData(1);
  assert(left.length>32000 && left.every(v=>Number.isFinite(v)&&Math.abs(v)<1) &&
    left.some((v,i)=>Math.abs(v-right[i])>.01),'stereo instruments with decay');
  const same=buffer=>left.every((v,i)=>v===buffer.getChannelData(0)[i]);
  assert(same(play(seq,'ada')) && !same(play(seq,'gateway')),'stable score and distinct soloists');
  seq[63]=65535;
  assert(!same(play(seq,'ada')),'last symbol affects the score');
  assert(Math.abs(audio.pending()-512)<.01,'ring-out does not hold the cursor');
  play([42],'calculator');
  assert(audio.pending()===240 && audio.tokenMs(4,1)===60,'short handoffs are audible');
  audio.stop();clips.length=0;
  audio.speak(new Uint16Array(4096),4,'reader');
  assert(clips.length<=5 && Math.abs(audio.pending()-8192)<.01,'bounded lookahead');
  audio.setMode('spoken');
  assert(clips.every(v=>v.stopped) && !audio.pending(),'style change clears the score');
  audio.cue('running','private-id');
  audio.cue('running','private-id');
  audio.cue('fari','private-id','work_report');
  const firstWord=spoken[0];
  assert(firstWord.voice===local && firstWord.text==='Work started.' && spoken.length===1,'local role, no identifier');
  firstWord.onboundary({name:'word',charIndex:0,charLength:4});
  assert(words.length===1 && words[0].join()==='0,4','word cursor');
  firstWord.onend();
  assert(spoken.length===2 && spoken[1].text.includes('progress report'),'duplicate public cues coalesce');
  spoken[1].onend();
  audio.narrate('Private excerpt.',4);
  const u=spoken.at(-1), late=u.onend;
  assert(u.rate===2 && captions.at(-1)[1] && audio.pending(),'private speech waits on the voice');
  audio.setVolume(0);
  late();
  assert(!timer && !audio.pending() && !captions.at(-1)[0] && cancels===1,'mute cancels and clears');
  audio.setVolume(.5);
  voices=[remote,{lang:'en-GB'}];
  window.speechSynthesis.onvoiceschanged?.();
  audio.narrate('Local only.',1);
  assert(spoken.length===3 && captions.at(-1)[0]==='Captions only · Local only.','no remote or implicit voice');
  timer();
  assert(!audio.pending(),'caption pacing completes');
  const callsBefore=getVoicesCalls;
  audio.narrate('Cached miss.',1);
  assert(getVoicesCalls===callsBefore,'localVoice cached across calls until voiceschanged');
  timer();
  voices=[local];
  window.speechSynthesis.onvoiceschanged?.();
  audio.narrate('Device error.',1);
  spoken.at(-1).onerror();
  assert(captions.at(-1)[0].startsWith('Captions only'),'voice error falls back to captions');
  audio.stop();
  audio.narrate('Stalled.',1);timer();
  assert(!audio.pending() && cancels===2,'voice timeout releases the player');
  document.hidden=true;
  audio.narrate('Hidden.',1);
  assert(!audio.pending(),'no speech in background');
  document.hidden=false;
  let occluded=true;
  window.__nectere.api={isHostOccluded:()=>occluded};
  audio.narrate('Occluded.',1);
  assert(!audio.pending(),'no speech while occluded');
  occluded=false;
  audio.disable();
  window.AudioContext=undefined;
  window.speechSynthesis=undefined;
  audio.narrate('Inactive.',1);
  assert(!audio.pending() && await audio.enable(),'explicit activation required without Web Audio');
  audio.narrate('Visible.',1);
  assert(audio.pending() && captions.at(-1)[0].includes('Visible.'),'captions work without audio APIs');
  audio.disable();
})());
`)
}
