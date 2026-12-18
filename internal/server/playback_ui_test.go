package server

import "testing"

func TestPlaybackTimeline(t *testing.T) {
	runJSHarness(t, "playback-timeline", []string{"assets/js/07_timeline.js"}, false, "", `
const { pipeline, countAt, liveFeed } = window.__nectere.playbackTimeline;
const start = Date.parse('2026-12-17T10:00:00Z');
const ts = ms => new Date(start + ms).toISOString();
const run = { status: 'completed', created_at: ts(0), finished_at: ts(19), nodes: [
  {id:'build', name:'Build', agent:'agent', status:'completed', started_at:ts(10), finished_at:ts(15),
    previous:[{status:'failed',started_at:ts(1),finished_at:ts(4)}]},
  {id:'docs',status:'completed',started_at:ts(2),finished_at:ts(15)},
  {id:'rollout',status:'skipped',finished_at:ts(16)}
]};
const original = JSON.stringify(run);
const result = pipeline(run);
assert(original === JSON.stringify(run), 'replay mutated the run');
assert(!result.partial && result.start === start && result.end === start + 19, 'bounds');
const events = result.events;
assert(events.map(e=>e.id + '/' + e.kind).join() ===
  'build/running,docs/running,build/failed,build/running,build/completed,docs/completed,rollout/skipped',
  'parallel branches, skips and resume');
assert(countAt(events,start) === 0 && countAt(events,start+15) === 6 && countAt(events,start+20) === 7, 'seek includes tied events');
assert(new Set(events.map(e=>e.key)).size === events.length,'distinct passes');
const old = pipeline({created_at:ts(0),status:'failed',nodes:[{id:'a',status:'failed',started_at:ts(2)}]});
assert(old.partial && old.events.length === 1 && old.end === start+2 && old.events[0].unknownEnd,
  'an interrupted attempt with no finish is neither an ongoing task nor a timed failure');
const interrupted = pipeline({created_at:ts(0),status:'running',nodes:[{id:'a',status:'running',started_at:ts(7),
  previous:[{status:'failed',started_at:ts(1)}]}]});
assert(interrupted.partial && interrupted.events[0].unknownEnd && !interrupted.events[1].unknownEnd,
  'the interrupted interval stays separate from the live attempt');
const feed = liveFeed();
assert(!feed.update('a',events.slice(0,3)).length, 'opening Listen is quiet');
assert(feed.update('a',events)[0] === events[3], 'resume start');
assert(!feed.update('a',events).length, 'repeat delivery');
assert(!feed.update('b',events.slice(4,5)).length && !feed.update('b',events.slice(0,5)).length, 'switch and backfill');
assert(feed.update('b',events)[0] === events[5], 'new event with identical timestamp');
feed.reset();
assert(!feed.update('b',events).length, 'visible again');
`)
}

func TestPlaybackLiveControls(t *testing.T) {
	runJSHarness(t, "playback-controls", []string{"assets/js/07_timeline.js", "assets/js/07_playback.js"}, false, `
const buttons = {}, cues = [], pending = [], timers = new Map();
let timerId = 0, frame;
function element() {
  return {
    dataset:{}, style:{setProperty(){}}, classList:{toggle(){}}, value:'',
    addEventListener(type,fn){this[type]=fn}, setAttribute(k,v){this[k]=v},
    append(){}, options:[], add(opt){this.options.push(opt.value);if (!this.value) this.value=opt.value}, showModal(){this.open=true},
    replaceChildren(){this.value='';this.options=[]}, querySelector(){return this},
  };
}
const qs = id => buttons[id] ||= element();
globalThis.document = {getElementById:qs, createElement:element, createDocumentFragment:element,addEventListener(){}};
globalThis.addEventListener=()=>{};
globalThis.Option=class {constructor(text,value){this.value=value}};
globalThis.AbortController=class {abort(){}};
globalThis.requestAnimationFrame=fn=>{ frame=fn; return 1; };
globalThis.cancelAnimationFrame=()=>{ frame=null; };
globalThis.setTimeout=fn=>{timers.set(++timerId,fn);return timerId;};
globalThis.clearTimeout=id=>timers.delete(id);
if (typeof performance==='undefined') globalThis.performance={now:()=>0};
const N = window.__nectere = {
  state:{},
  ui:{showToast(){}},
  swarmTimeline:{build(sw,entries){return {events:entries}}},
  listenAudio:{async enable(){return true},disable(){},stop(){},setVolume(){},cue(kind,id){cues.push(id+'/'+kind)}},
  api:{fetch(path){
    if(path==='/api/playback/runs')return Promise.resolve({runs:[{run_id:'a',pipeline_name:'Task'}]});
    assert(path==='/api/playback/runs/a','no execution API requests');
    return new Promise(fn=>pending.push(fn));
  }}
};
`, `
runPromise((async()=>{
  const send = async (i,n) => {
    const ts = m => new Date(100000+m).toISOString();
    pending[i]({run:{status:'running', created_at:ts(0),
      nodes:Array.from({length:n},(_,j)=>({id:'n'+j,status:'running',started_at:ts(j+1)}))}});
    await Promise.resolve();
  };
  N.runPlayback.bind();
  qs('replay-speed').value = 'fit';
  await qs('replay-open').onclick();
  await send(0,1);
  assert(frame, 'initial replay animates');
  frame(performance.now() + 1000);
  assert(qs('replay-position').textContent === '0 / 1 events' && qs('replay-play').textContent === 'Pause',
    'Fit makes a millisecond run visible');
  qs('replay-play').onclick();
  await qs('replay-audio').onclick();
  qs('replay-live').onclick();
  await send(1,2);
  assert(!cues.length,'Go live does not play the backlog');
  N.runPlayback.sync({});
  N.runPlayback.refresh('a');
  timers.get(timerId)();
  await send(2,3);
  assert(cues.join()==='n2/running','new pipeline step plays once without an active swarm');
  N.runPlayback.refresh('a');
  timers.get(timerId)();
  qs('replay-live').onclick();
  qs('replay-live').onclick();
  await send(4,5);
  await send(3,4);
  assert(qs('replay-counts').textContent.includes('5 running'), 'late update must not rewind the selection');
  qs('replay-prev').onclick();
  assert(!N.runPlayback.liveRunId() && qs('replay-counts').textContent.includes('4 running'),'stepping leaves live mode');
  qs('replay').open=false;
  qs('replay').close();
  assert(!frame && !timers.size, 'dialog leaves no refreshes or frames');
  N.state.activeSwarm = {swarm_id:'sw'};
  await qs('listen-live').onclick();
  N.state.boardSwarmId = 'sw';
  const event = {id:'board',kind:'fari',at:10,key:'one'};
  N.state.boardEntries = [event];
  N.runPlayback.sync(N.state);
  assert(cues.length===2,'the initial board arriving after Listen never sounds historical notes');
  N.state.boardEntries = [event,{...event,key:'two',at:11}];
  N.runPlayback.sync(N.state);
  assert(cues.length===3 && cues[2]==='board/fari','a new delivery on the loaded board plays once');

  N.listenAudio.mode=()=>'spoken';
  N.state.boardEntries=N.state.boardEntries.concat(['running','fari','waiting','completed'].map((kind,i)=>
    ({id:'n'+i,kind,at:20+i,key:'k'+i})));
  N.runPlayback.sync(N.state);
  assert(cues.slice(3).join()==='n0/running,n1/fari,n2/waiting,n3/completed','spoken bursts keep event order');
  let stopped=false;
  N.listenAudio.stop=()=>{stopped=true};
  N.runPlayback.sync({...N.state,selectedSwarmId:'another'});
  assert(stopped,'switching swarms stops stale narration');
  await qs('listen-live').onclick();
  N.swarmTimeline.build=()=>({nodes:[],events:[]});
  let opened='', available=true;
  N.recording={adaID:'ada-agents', bind(){}, available(){return available}, opened(){return !!opened},
    open(id){opened=id}, close(){opened=''}, observe(){}};
  N.runPlayback.bind();
  const source=qs('replay-source');
  const select=id=>{source.value=id;source.onchange()};
  const close=()=>{qs('replay').open=false;qs('replay').close()};
  await qs('listen-ada').onclick();
  assert(opened==='ada-agents' && source.value===opened && qs('replay-views').hidden && !qs('tape').hidden,
    'dedicated Ada shortcut bypasses public activity');
  assert(source.options.join()==='swarm,ada-agents,a'&&!N.runPlayback.liveRunId(),'private selection has no run subscription');
  select('swarm');
  assert(!opened && qs('tape').hidden,'swarm switch closes Ada');
  qs('replay-recording').onclick();
  assert(opened==='sw','swarm keeps its own recording');
  select('ada-agents');
  assert(opened==='ada-agents','switch from swarm recording to Ada');
  close();
  const fetch=N.api.fetch;
  let finish;
  N.api.fetch=()=>new Promise(resolve=>finish=resolve);
  const opening=qs('replay-open').onclick();
  select('ada-agents');
  finish({runs:[{run_id:'a'}]});
  await opening;
  assert(opened==='ada-agents' && source.options.includes('a'),'quick Ada selection preserves pending run list');
  close();
  N.api.fetch=fetch;
  N.state={};
  await qs('replay-open').onclick();
  assert(!opened && source.value==='a' && source.options.includes('ada-agents'),'newest run still opens by default');
  select('ada-agents');
  assert(opened==='ada-agents','Ada recording independent of active swarm');
  await send(pending.length-1,2);
  assert(!frame && !qs('tape').hidden,'late run cannot interrupt Ada recording');
  close();
  N.api.fetch=async()=>{throw new Error('No pipeline manager')};
  await qs('listen-ada').onclick();
  assert(opened==='ada-agents' && !qs('tape').hidden,'direct access without a run manager');
  close();
  available=false;
  N.runPlayback.bind();
  await qs('replay-open').onclick();
  assert(!opened && qs('listen-ada').hidden && !source.options.includes('ada-agents'),'no private entry on hosted dashboards');
  close();
})());
`)
}

func TestPlaybackPerfAndContracts(t *testing.T) {
	runJSHarness(t, "playback-perf-contracts", []string{"assets/js/07_timeline.js", "assets/js/07_playback.js"}, false, `
const buttons = {}, cues = [], timers = new Map();
let timerId = 0, frame, occluded = false, boardSyncs = [], stopCount = 0;
function element(tag) {
  const cls = new Set();
  const el = {
    tag: tag||'div', dataset:{}, style:{setProperty(k,v){this[k]=v}},
    classList:{
      toggle(c,force){ const on = force !== undefined ? !!force : !cls.has(c); if(on) cls.add(c); else cls.delete(c); return on; },
      contains(c){ return cls.has(c); }
    },
    value:'', children:[], options:[], scrollTop:0, clientHeight:200,
    addEventListener(type,fn){this[type]=fn}, setAttribute(k,v){this[k]=v},
    append(...a){for(const x of a){x.parentNode=this;this.children.push(x)}},
    insertBefore(node,ref){
      const idx=this.children.indexOf(node); if(idx>=0) this.children.splice(idx,1);
      node.parentNode=this;
      const ridx=ref?this.children.indexOf(ref):-1;
      if(ridx>=0) this.children.splice(ridx,0,node); else this.children.push(node);
    },
    remove(){if(this.parentNode){const i=this.parentNode.children.indexOf(this);if(i>=0)this.parentNode.children.splice(i,1);this.parentNode=null;}},
    add(opt){this.options.push(opt.value);if (!this.value) this.value=opt.value},
    showModal(){this.open=true},
    replaceChildren(...a){this.value='';this.options=[];this.children=[];this.append(...a)},
    querySelector(){return this},
    closest(sel){return sel==='.rp-dot'&&this.className==='rp-dot'?this:null},
  };
  return el;
}
const qs = id => buttons[id] ||= element();
let hostVisCb;
globalThis.document = {hidden:false, getElementById:qs, createElement:element, createDocumentFragment:element, addEventListener(){}};
globalThis.addEventListener=(type,fn)=>{if(type==='nectere:host-visibility')hostVisCb=fn};
globalThis.Option=class {constructor(text,value){this.value=value}};
globalThis.AbortController=class {abort(){}};
globalThis.requestAnimationFrame=fn=>{ frame=fn; return 1; };
globalThis.cancelAnimationFrame=()=>{ frame=null; };
globalThis.setTimeout=(fn,ms)=>{timers.set(++timerId,fn);return timerId;};
globalThis.clearTimeout=id=>timers.delete(id);
if (typeof performance==='undefined') globalThis.performance={now:()=>0};
const N = window.__nectere = {
  state:{},
  ui:{showToast(){}},
  swarm:{syncBoardForActiveSwarm(sw){boardSyncs.push(sw.swarm_id);return Promise.resolve();}},
  swarmTimeline:{build(sw,entries){return {start:1000,end:sw.status==='completed'?2000:0,nodes:sw._nodes||[],events:sw._events||[]}}},
  listenAudio:{async enable(){return true},disable(){},stop(){stopCount++},setVolume(){},cue(kind,id){cues.push(id+'/'+kind)}},
  api:{isHostOccluded:()=>occluded, fetch(){return Promise.resolve({runs:[]})}}
};
`, `
runPromise((async()=>{
  N.runPlayback.bind();
  assert(N.runPlayback.isListening()===false, 'isListening starts false');
  const nodes = Array.from({length:50}, (_,i)=>({id:'t'+i, name:'Task '+i, agent:'w'}));
  const events = Array.from({length:50}, (_,i)=>({id:'t'+i, at:1000+i*10, kind:i%5===0?'completed':'running', key:'k'+i, label:'L'}));
  N.state.activeSwarm = {swarm_id:'sw1', status:'active', _nodes:nodes, _events:events};
  N.state.boardSwarmId = ''; N.state.boardEntries = [];
  await qs('listen-live').onclick();
  assert(N.runPlayback.isListening()===true, 'topbar Listen sets isListening()');
  assert(boardSyncs.includes('sw1'), 'Listen triggers board sync when board not loaded');
  N.state.boardSwarmId = 'sw1';
  N.runPlayback.sync(N.state);
  cues.length = 0;
  const burstEvents = events.slice();
  for(let i=0;i<25;i++) burstEvents.push({id:'t'+i, at:1600+i, kind:i===12?'fari':i===20?'completed':'running', op:'task_create', key:'bk'+i, label:'B'});
  N.state.activeSwarm = {...N.state.activeSwarm, _events:burstEvents};
  N.runPlayback.sync(N.state);
  assert(cues.length===3 && cues.includes('t12/fari') && cues.includes('t20/completed'), 'cue prioritizes op+done without double-cueing and breaks at 3: '+cues.join());
  await qs('listen-live').onclick();
  assert(N.runPlayback.isListening()===false, 'Listen off clears isListening');
  qs('replay-open').onclick();
  await Promise.resolve();
  const initialRows = qs('replay-lanes').children.filter(c=>c.className==='replay-row');
  assert(initialRows.length===50, 'renders 50 initial lane rows');
  assert(qs('replay-lanes').style['--rp-progress']===undefined, 'no --rp-progress CSS var on #replay-lanes');
  const overlay = qs('replay-lanes').children.find(c=>c.className==='rp-overlay');
  assert(overlay && overlay.children[1].children[1].style.transform.startsWith('translate3d('), 'shared GPU playhead transform');
  qs('replay-live').onclick();
  assert(N.runPlayback.isListening()===true, 'live swarm Replay sets isListening()');
  const nodes2 = [...nodes, {id:'t50', name:'Task 50', agent:'w'}];
  const events2 = [...burstEvents, {id:'t50', at:1700, kind:'running', key:'k50', label:'Started'}];
  N.state.activeSwarm = {...N.state.activeSwarm, _nodes:nodes2, _events:events2};
  N.runPlayback.sync(N.state);
  for (const fn of timers.values()) fn();
  const afterRows = qs('replay-lanes').children.filter(c=>c.className==='replay-row');
  assert(afterRows.length===51 && afterRows.slice(0,50).every((r,i)=>r===initialRows[i]), 'keyed-diff preserves existing row DOM nodes');
  qs('replay-prev').onclick();
  assert(!N.runPlayback.isListening() && qs('replay-position').textContent.startsWith('75 / 76'), 'step backwards incremental paint');
  qs('replay-next').onclick();
  assert(qs('replay-position').textContent.startsWith('76 / 76'), 'step forwards incremental paint');
  qs('replay-live').onclick();
  assert(N.runPlayback.isListening()===true, 're-enabled live before occlusion');
  const stopsBefore = stopCount;
  occluded = true; hostVisCb();
  assert(!N.runPlayback.isListening() && stopCount > stopsBefore, 'occlusion stops live audio/timers');
  occluded = false; hostVisCb();
  assert(N.runPlayback.isListening()===true, 'unhide resumes live via resumeLiveOnShow');
  qs('replay').open=false; qs('replay').close();
})());
`)
}
