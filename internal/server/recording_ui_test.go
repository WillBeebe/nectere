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

  // The same ID can arrive on two gateways. Keep separate calls, mix
  // only the conversation by default, and never derive time from polling.
  active=false;
  stream.splice(1);
  function host(label,at,from,to,kind,tokens,swarm){
    add(from,to,kind,tokens,swarm);
    Object.assign(stream.at(-1),{origin:label,at});
  }
  host('One',800,'ada','gateway','teach',[4]);
  host('One',1200,'ada','gateway','part',[23]);
  host('One',1250,'ada','gateway','end',[]);
  host('Two',1300,'ada','gateway','part',[5]);
  host('One',1950,'ada','gateway','clarify',[7]);
  host('One',4400,'reader','gateway','refer',[7],'private-worker');
  host('One',4490,'gateway','ada','refer',[7]);
  let at, entries, from, speed;
  N.listenAudio.mode=()=>'classic';
  N.listenAudio.timeline=(list,rate,start)=>{
    entries=list.slice();speed=rate;at=from=start;
    return {position:()=>at,append:list=>entries.push(...list),duration:()=>entries.at(-1).at+8};
  };
  q('timing').value='recorded'; q('mix').value='conversation';
  player.open('ada-agents');await flush();await select();
  assert(q('call').children.length===3 && q('call').children[1].textContent.includes('One') &&
    q('call').children[2].textContent.includes('No final reply'),'origin and incomplete call summaries');
  assert(!JSON.stringify(q('call').children).includes('private'),'call picker keeps IDs private');
  q('call').value='1';q('call').onchange();
  await q('play').onclick();
  assert(from===0&&speed===1&&entries.map(e=>e.at).join()==='0,50,3200','original millisecond offsets');
  assert(entries.flatMap(e=>[...e.tokens]).join()==='23,7','replay each turn once');
  at=1800;frame();await q('play').onclick();
  assert(!frame && q('position').value===1800,'pause inside silence');
  await q('play').onclick();assert(from===1800,'resume inside silence');
  q('position').oninput({target:{value:'3100'}});
  await q('play').onclick();assert(from===3100,'seek to just before reply');
  at=3201;frame();assert(q('now').textContent.includes('Reader'),'reply focus follows clock');
  at=3300;frame();assert(!frame,'recorded playback ends');
  q('mix').value='all';q('mix').onchange();
  q('position').oninput({target:{value:'0'}});
  await q('play').onclick();
  assert(entries.map(e=>e.at).join()==='0,400,450,1150,3600,3690','all signed hops retained');
  active=true; q('refresh').onclick(); await flush();
  entries=[]; await q('live').onclick();
  assert(q('call').value===''&&!entries.length,'live all calls skips existing frames');
  host('Two',7000,'ada','gateway','part',[65]);
  q('refresh').onclick();await flush();
  assert(entries.length===1&&from===entries[0].at-300,'first live note has pre-roll');
  at=9000;
  host('Two',7650,'reader','gateway','refer',[66],'private-worker');
  q('refresh').onclick();await flush();
  assert(entries[1].at>at&&entries[1].tokens[0]===66,'late reply is audible');
  q('call').value='2';q('call').onchange();
  await q('play').onclick();
  assert(entries.at(-1).at===6350,'live adjustment never rewrites recorded timing');
  q('lock').onclick(); await flush();
  assert(!frame&&q('call').children.length===1&&!q('clock').textContent,'lock forgets calls and times');
})());
`)
}

func TestRecordingPlayerVirtualAndNFRM(t *testing.T) {
	runJSHarness(t, "recording-virtual-nfrm", []string{"assets/js/07_recording.js"}, true, `
const elements = {}, calls = [], notes = [], said = [];
let audioMode = 'classic';
let data, hiddenCb, hostVisCb, frame, pollTimer, scrollIntoViewCalls = 0, occluded = false, fmtCalls = 0, dtfConstructs = 0;
const OrigDTF = Intl.DateTimeFormat;
Intl.DateTimeFormat = function(...args){
  dtfConstructs++;
  const inst = new OrigDTF(...args);
  return { format(v){ fmtCalls++; return inst.format(v); } };
};
function element(tag){
  const el = {tag:tag||'div', hidden:false, value:'1', children:[], dataset:{}, style:{},
    scrollTop:0, clientHeight:260,
    append(...c){for(const x of c){x.parentNode=this;this.children.push(x)}},
    replaceChildren(...c){this.children=[];this.append(...c)},
    setAttribute(k,v){this[k]=v},removeAttribute(k){delete this[k]},
    closest(sel){return sel==='button'&&this.tag==='button'?this:null},
    scrollIntoView(){scrollIntoViewCalls++}
  };
  return el;
}
const get=id=>elements[id] ||= element(id.startsWith('tape-')?id.slice(5):'div');
const q=name=>get('tape-'+name);
globalThis.document={hidden:false,getElementById:get,createElement:element,createDocumentFragment:element,
  addEventListener(type,fn){if(type==='visibilitychange')hiddenCb=fn}};
globalThis.addEventListener=(type,fn)=>{if(type==='nectere:host-visibility')hostVisCb=fn};
globalThis.requestAnimationFrame=fn=>{frame=fn;return 1};
globalThis.cancelAnimationFrame=()=>{frame=null};
globalThis.setTimeout=(fn,ms)=>{if(ms===0){Promise.resolve().then(fn);return 999;} pollTimer=fn; return 1;};
globalThis.clearTimeout=()=>{pollTimer=null};
function encodeNFRM(meta, tokenArrays){
  let metaStr = JSON.stringify(meta);
  const enc = new TextEncoder();
  let metaBytes = enc.encode(metaStr);
  // Force an odd metaLen so 8 + metaLen is misaligned for uint16 tokens.
  if (metaBytes.length % 2 === 0) {
    metaStr += ' ';
    metaBytes = enc.encode(metaStr);
  }
  let tokCount = 0;
  for (const t of tokenArrays) tokCount += t.length;
  const buf = new ArrayBuffer(8 + metaBytes.length + tokCount * 2);
  const u8 = new Uint8Array(buf);
  u8[0]=0x4e; u8[1]=0x46; u8[2]=0x52; u8[3]=0x4d;
  const dv = new DataView(buf);
  dv.setUint32(4, metaBytes.length, true);
  u8.set(metaBytes, 8);
  let off = 8 + metaBytes.length;
  for (const arr of tokenArrays) {
    for (let i = 0; i < arr.length; i++) {
      dv.setUint16(off, arr[i], true);
      off += 2;
    }
  }
  return buf;
}
const key='x'.repeat(43)+'=', file={size:45,async text(){return key+'\n'}};
const total=600;
const fullFrames = [];
for (let i=1;i<=total;i++){
  fullFrames.push({
    sequence:i, op:'ada_agent', kind:'part', from:'ada', to:'gateway',
    call:'call-secret', id:'id-'+i, hash:'h'+i, previous:i>1?'h'+(i-1):'',
    at:1700000000000+i*100, build:'1.20.2', policy:'p'.repeat(64),
    tokens:[42, 0xfe01, 65535], payload:'secret payload #'+i
  });
}
let active=false, pageCalls=0, pendingPollResolve=null, lastPollSignal=null, binRequests=[], jsonRequests=[];
window.__nectere={
  listenAudio:{mode:()=>audioMode, narrate(txt){if(txt)said.push(txt)}, stop(){},async enable(){return true},setVolume(){},pending(){return 0},tokenMs(){return 8},
    speak(seq){if(seq.length)notes.push([...seq])}},
  evidence:{render(el,view){data=view}},
  api:{
    isHostOccluded:()=>occluded,
    async fetch(url,opts){
      const req=JSON.parse(opts.body);
      jsonRequests.push(req);
      calls.push(req.action);
      if(req.action==='status') return {policy:'approved',instructions:true,private:true,status:{exists:true,active,count:fullFrames.length}};
      if(req.action==='start'){ active=true; return {status:{exists:true,active:true,count:fullFrames.length}}; }
      if(req.action==='verify') return {count:fullFrames.length, root:fullFrames.at(-1).hash, status:{exists:true,active,count:fullFrames.length}};
      if(req.action==='read'){
        assert(req.limit===1 && req.lite===false,'single frame body fetch uses limit=1 lite=false');
        const slice=fullFrames.slice(req.after, req.after+1);
        return {status:{exists:true,active,count:fullFrames.length}, frames:slice, more:false};
      }
      return {status:{exists:true,active,count:fullFrames.length}};
    },
    async fetchBinary(url,opts){
      const req=JSON.parse(opts.body);
      binRequests.push(req);
      assert(req.format==='bin' && req.lite===true, 'binary read sends format=bin lite=true');
      if(pendingPollResolve==='arm'){
        lastPollSignal=opts.signal;
        return new Promise((resolve,reject)=>{
          pendingPollResolve=resolve;
          opts.signal?.addEventListener('abort',()=>reject(Object.assign(new Error('Aborted'),{name:'AbortError'})));
        });
      }
      // Inject empty pages before pages 2 and 4 to verify retries resets whenever incoming.length > 0.
      pageCalls++;
      if(pageCalls===2 || pageCalls===4){
        return {ok:true, contentType:'application/octet-stream', buffer:encodeNFRM({
          status:{exists:true,active,count:fullFrames.length}, more:true, frames:[]
        }, [])};
      }
      const start=req.after;
      const chunk=fullFrames.slice(start, start+100);
      const liteFrames=chunk.map(f=>({
        sequence:f.sequence, op:f.op, kind:f.kind, from:f.from, to:f.to, call:f.call,
        id:f.id, hash:f.hash, previous:f.previous, at:f.at, build:f.build, policy:f.policy,
        token_count:f.tokens.length, has_body:true
      }));
      const more = start + chunk.length < fullFrames.length;
      return {ok:true, contentType:'application/octet-stream', buffer:encodeNFRM({
        status:{exists:true,active,count:fullFrames.length}, more, frames:liteFrames
      }, chunk.map(f=>f.tokens))};
    }
  }
};
`, `
runPromise((async()=>{
  const player=window.__nectere.recording;
  const flush=async()=>{for(let i=0;i<40;i++)await Promise.resolve()};
  player.bind();
  // observe skips when occluded.
  occluded=true; player.observe('sw-occ'); assert(!calls.includes('status'),'observe skips when occluded');
  occluded=false; player.open('swarm'); await flush();
  q('file').onchange({target:{files:[file]}}); await flush();
  const btns=()=>q('events').children.filter(c=>c.className==='tape-event');
  assert(btns().length>0 && btns().length<=48, 'virtualized #tape-events renders <=48 buttons: '+btns().length);
  assert(q('events').children.some(c=>c.className==='tape-spacer'), 'virtualized #tape-events uses spacers');
  assert(scrollIntoViewCalls===0, 'no scrollIntoView forced layout');
  assert(dtfConstructs===1 && fmtCalls>0 && fmtCalls<=48, 'single cached Intl.DateTimeFormat formats only rendered rows on 600-row load: '+fmtCalls);
  const fmtBeforeScroll = fmtCalls;
  // Scroll down to row 400.
  q('events').scrollTop = 400 * 42;
  q('events').onscroll();
  const midIndices=btns().map(b=>Number(b.dataset.index));
  assert(btns().length<=48 && midIndices.some(i=>i>=395 && i<=405), 'scroll window renders around 400');
  assert(fmtCalls > fmtBeforeScroll && fmtCalls <= fmtBeforeScroll + 48, 'scroll formats only newly visible rows');
  const row400 = btns().find(b=>Number(b.dataset.index)===400);
  assert(row400 && /\d/.test(row400.children[0].textContent), 'rendered row 400 has formatted time');
  // Click row 400 and open content to verify NFRM misaligned LE uint16 decode + lazy body fetch + 32-entry LRU.
  q('events').onclick({target:row400});
  q('content').open=true; q('content').ontoggle(); await flush();
  assert(q('symbols').children.some(c=>c.textContent==='<42>') && q('data').textContent.includes('secret payload #401'),
    'NFRM misaligned uint16 tokens and lazy single-frame body fetch reveal payload');
  const readCountAt400 = jsonRequests.filter(r=>r.action==='read').length;
  for(let k=0;k<35;k++){ q('next').onclick(); await flush(); }
  const readCountAt435 = jsonRequests.filter(r=>r.action==='read').length;
  assert(readCountAt435 === readCountAt400 + 35, 'fetched 35 bodies sequentially');
  // Stepping back within 32 entries hits the LRU cache (0 network reads).
  for(let k=0;k<5;k++){ q('prev').onclick(); await flush(); }
  assert(jsonRequests.filter(r=>r.action==='read').length === readCountAt435, '32-entry body LRU caches recent frames');
  // Seeking back to row 400 (35 entries behind 435) triggers a re-fetch because LRU evicted it.
  q('position').oninput({target:{value:'40000'}}); await flush();
  assert(jsonRequests.filter(r=>r.action==='read').length === readCountAt435 + 1, '32-entry body LRU evicts entries beyond 32');
  assert(scrollIntoViewCalls===0, 'seek uses computed scrollTop without scrollIntoView');
  // Verify still succeeds with intact sequence/hash/at/build/policy.
  q('verify').onclick(); await flush();
  assert(data.verified && data.root===fullFrames.at(-1).hash, 'verify works unchanged on lite NFRM frames');
  // Live waiting stops rAF spin and background poll aborts on explicit verify click.
  active=true; q('record').onclick(); await flush();
  assert(!frame, 'live waiting does not spin 60 FPS rAF');
  assert(typeof pollTimer==='function', 'poll scheduled');
  pendingPollResolve='arm';
  pollTimer();
  assert(!q('verify').disabled, 'background poll does not disable explicit action buttons');
  q('verify').onclick(); await flush();
  assert(lastPollSignal?.aborted===true, 'explicit verify aborts in-flight background long-poll');
  assert(calls.filter(c=>c==='verify').length===2, 'explicit verify ran immediately without being dropped');
  // Spoken mode with read-text checked lazily fetches single-frame body before narrating.
  active=false; q('refresh').onclick(); await flush();
  audioMode='spoken';
  window.__nectere.handoffs={frame:(f,all,read)=>read?(f.payload||''):f.kind};
  player.soundChanged();
  q('content').open=false;
  q('read-text').checked=true; q('read-text').onchange();
  q('position').oninput({target:{value:'10000'}}); await flush();
  const readsBeforeSpoken = jsonRequests.filter(r=>r.action==='read').length;
  await q('play').onclick(); await flush();
  assert(jsonRequests.filter(r=>r.action==='read').length > readsBeforeSpoken && said.some(s=>s.includes('secret payload #')),
    'spoken read-text lazily fetches single-frame body for phrase');
  q('lock').onclick(); await flush();
  assert(!q('events').children.length && !q('data').textContent, 'lock clears virtualized DOM and caches');
})());
`)
}
