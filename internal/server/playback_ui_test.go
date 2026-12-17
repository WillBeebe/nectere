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
    append(){}, add(opt){if (!this.value) this.value=opt.value}, showModal(){this.open=true},
    replaceChildren(){this.value=''}, querySelector(){return this},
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
})());
`)
}
