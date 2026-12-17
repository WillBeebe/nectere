package server

import "testing"

func TestRecordingPlayer(t *testing.T) {
	runJSHarness(t, "recording-player", []string{"assets/js/07_recording.js"}, false, `
const elements = {}, calls = [], notes = [];
let data, hidden, frame, late, mode = 'start';
function element(){
  return {hidden:false, value:'1', children:[],dataset:{},
    append(...c){this.children.push(...c)},replaceChildren(...c){this.children=c},
    setAttribute(k,v){this[k]=v},removeAttribute(k){delete this[k]},scrollIntoView(){}
  };
}
const get=id=>elements[id] ||= element();
const q=name=>get('tape-'+name);
globalThis.document={hidden:false,getElementById:get,createElement:element,createDocumentFragment:element,
  addEventListener(type,fn){if(type==='visibilitychange')hidden=fn}};
globalThis.addEventListener=()=>{};
globalThis.requestAnimationFrame=fn=>{frame=fn;return 1};
globalThis.cancelAnimationFrame=()=>{frame=null};
globalThis.setTimeout=()=>1;
globalThis.clearTimeout=()=>{};
const key='x'.repeat(43)+'=', file={size:45,async text(){return key+'\n'}};
const first={sequence:1,op:'recording_start',hash:'1',config:'private settings',at:1};
const second={sequence:2,op:'nex_fari',kind:'say',hash:'2',previous:'1',at:2,from:'a',to:'b',tokens:[42,0,65535],payload:'private words'};
const third={sequence:3,op:'recording_stop',kind:'operator',hash:'3',previous:'2',at:3};
const status={exists:true,active:false,count:3};
window.__nectere={
  listenAudio:{stop(){},async enable(){return true},setVolume(){},pending(){return 0},tokenMs(){return 8},
    speak(seq){if(seq.length)notes.push([...seq])}},
  evidence:{render(el,view){data=view}},
  api:{async fetch(url,opts){
    assert(!url.includes(key)&&opts.method==='POST'&&opts.cache==='no-store','no key in URL or cache');
    const req=JSON.parse(opts.body);
    calls.push(req.action);
    if(req.action==='status')return {policy:'approved',instructions:true,private:true,status:mode==='start'?{exists:false}:status};
    if(req.action==='start'){
      assert(req.policy==='approved'&&req.key===key,'bind start to displayed policy');
      mode='read';
      return {status:{exists:true,active:true,count:1}};
    }
    if(req.action==='verify')return {count:3,root:'3',status};
    if(mode==='late')return new Promise(resolve=>late=resolve);
    assert(req.action==='read'&&req.key===key,'read only after explicit key');
    return {status,frames:req.after===0?[first]:[second,third],more:false};
  }}
};
`, `
runPromise((async()=>{
  const player=window.__nectere.recording;
  const flush=async()=>{for(let i=0;i<30;i++)await Promise.resolve()};
  const select=async()=>{q('file').onchange({target:{files:[file]}});await flush()};
  player.bind(); player.open('swarm');await flush();
  assert(calls.join()==='status'&&!notes.length,'opening never records');
  await select(); q('record').onclick(); await flush();
  assert(calls.join()==='status,start,read,read','read final frame committed at stop: '+calls.join());
  frame();frame();
  assert(notes.length===1&&notes[0].join()==='42,0,65535','only speech is audible, no filler');
  assert(!q('data').textContent,'payload starts concealed');
  q('content').open=true;q('content').ontoggle();
  assert(q('data').textContent.includes('private words'),'explicit reveal');
  q('verify').onclick();await flush();
  assert(data.verified&&data.root==='3'&&!JSON.stringify(data).includes('private'),'receipt uses safe metadata');
  q('lock').onclick();await flush();
  assert(!frame&&!q('data').textContent&&!data&&!q('events').children.length,'lock clears playback');
  mode='late';await select();document.hidden=true;hidden();
  late({status,frames:[first,second,third]});await flush();
  assert(!q('data').textContent&&!q('events').children.length&&q('player').hidden,'late data cannot unlock hidden page');
  player.close();
})());
`)
}
