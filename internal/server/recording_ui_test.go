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

  document.hidden=false;
  const stream=[first];
  function add(from,to,kind,tokens,swarm='') {
    stream.push({op:'ada_agent',from,to,kind,tokens,agent_swarm:swarm,
      sequence:stream.length+1,previous:stream.at(-1).hash,hash:String(stream.length+1),at:stream.length,
      call:'private-call',id:'private-receipt',reply_to:'private-parent',payload:'private text',root:'private-root'});
  }
  let active=false;
  const snapshot=()=>({active,exists:active||stream.length>1,count:stream.length});
  window.__nectere.api.fetch=async(url,opts)=>{
    assert(url==='/api/playback/recordings/ada-agents','dedicated Ada source');
    const req=JSON.parse(opts.body);
    if(req.action==='status')return {status:snapshot(),private:true,policy:'ada-policy'};
    assert(req.key===key,'private action requires key');
    if(req.action==='start') {
      assert(req.policy==='ada-policy','start bound to displayed Ada policy');
      active=true;
      return {status:snapshot()};
    }
    if(req.action==='verify')return {status:snapshot(),count:stream.length,root:stream.at(-1).hash};
    assert(req.action==='read','no other agent operation');
    return {status:snapshot(),frames:stream.slice(req.after),more:false};
  };
  notes.length=0;
  player.open('ada-agents');await flush();
  assert(q('command').textContent.includes('--ada-agents --private') && !q('command').textContent.includes('--swarm'),
    'Ada requires a private policy independent of swarm selection');
  assert(!active&&!notes.length&&q('player').hidden,'no automatic capture');
  await select(); q('record').onclick(); await flush();
  assert(get('listen-ada').dataset.active==='true'&&!notes.length,'active Ada badge with a quiet live tail');
  add('ada','gateway','teach',[4]); add('gateway','ada','echo',[]);
  add('ada','gateway','part',[0,65535]); add('ada','gateway','end',[]);
  add('gateway','calculator','say',[0,65535],'private-worker');
  add('gateway','ada','which',[8]); add('ada','gateway','clarify',[42]);
  add('calculator','gateway','refer',[42],'private-worker');
  add('gateway','ada','echo',[3]); add('gateway','ada','refer',[42]);
  active=false; q('refresh').onclick();await flush();
  const heard='4,0,65535,0,65535,8,42,42,3,42';
  const drain=()=>{for(let i=0;frame&&i<20;i++)frame()};
  drain();
  assert(!frame && notes.flat().join()===heard, 'live transport and worker deliveries in order, silent empty frames');
  assert(get('listen-ada').dataset.active==='false' && q('now').textContent.includes('Gateway → Ada'), 'final reply and stopped badge');
  const rows=JSON.stringify(q('events').children);
  assert(rows.includes('Gateway → Calculator')&&rows.includes('Call 1')&&!rows.includes('private')&&!q('data').textContent,
    'list uses local call numbers and roles only');
  q('prev').onclick(); q('prev').onclick();
  q('content').open=true;q('content').ontoggle();
  for(const field of ['private-call','private-worker','private-parent','private-receipt','private-root','private text'])
    assert(q('data').textContent.includes(field),'explicit receipt reveal '+field);
  q('verify').onclick();await flush();
  assert(data.verified&&!JSON.stringify(data).includes('private'),'Ada checkpoint omits all call and payload fields');
  player.close();
  assert(!q('data').textContent&&!q('events').children.length&&!data,'switching clears Ada details');
  notes.length=0;
  player.open('ada-agents');await flush();await select();
  assert(!notes.length&&!q('content').open,'reopen locked and quiet');
  q('play').onclick();await flush();drain();
  assert(!frame && notes.flat().join()===heard,'replay matches live stream');
  const N=window.__nectere, said=[];
  N.listenAudio.mode=()=>'spoken';
  N.listenAudio.narrate=text=>{if(text)said.push(text)};
  N.handoffs={frame:(f,frames,read)=>read?f.payload:f.kind};
  player.soundChanged();
  assert(q('seek').disabled,'a sentence has no exact symbol cursor');
  active=true;
  q('refresh').onclick();await flush();
  q('live').onclick();await flush();drain();
  assert(!said.length,'live narration skips the backlog');
  add('ada','gateway','teach',[4]);
  q('refresh').onclick();await flush();drain();
  assert(said.join()==='teach','live handoff described without text');
  q('read-text').checked=true;q('read-text').onchange();
  q('speed').onchange();drain();
  assert(said.length===1,'idle speed and permission changes never repeat a private turn');
  add('gateway','reader','say',[42],'private-worker');
  q('refresh').onclick();await flush();drain();
  assert(said.join()==='teach,private text','new live handoff uses explicit consent');
  player.close();
  assert(!q('read-text').checked && !frame,'closing revokes consent');
})());
`)
}
