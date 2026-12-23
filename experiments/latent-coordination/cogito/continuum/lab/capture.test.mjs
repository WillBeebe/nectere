import assert from 'node:assert/strict'
import {test} from 'node:test'
import {atEndpoint,createMicSession,recordMicrophone} from './web/capture.js'

const tick=()=>new Promise(resolve=>setImmediate(resolve))
function deferred(){
 let resolve,reject
 const promise=new Promise((yes,no)=>{resolve=yes;reject=no})
 return {promise,resolve,reject}
}

// Exercise the microphone entry point without a device, network or ASR.
// Only Web Audio is simulated. The live frame converter and buffering run.
function fixture(t,{mode,grant,rate=48000}={}){
 const stats={stops:0,modules:0,resumes:0,opens:0,frames:[],packets:[],requests:0}
 const track={readyState:'live',stop(){stats.stops++}}
 const input={getTracks:()=>[track],getAudioTracks:()=>[track]}
 const access=()=>{stats.requests++;return grant?.promise||Promise.resolve(input)}
 const prev=Object.getOwnPropertyDescriptor(globalThis,'navigator')
 Object.defineProperty(globalThis,'navigator',{configurable:true,value:{mediaDevices:{getUserMedia:access}}})
 t.after(()=>{
  if(prev)Object.defineProperty(globalThis,'navigator',prev)
  else delete globalThis.navigator
  delete globalThis.AudioWorkletNode
 })
 class Node {
  connect(){}
  disconnect(){this.disconnected=true}
 }
 class Worklet extends Node {
  constructor(){
   super()
   if(mode==='construction')throw Error('Rejected processor')
   stats.worklet=this
   this.port={}
  }
 }
 globalThis.AudioWorkletNode=Worklet
 const ctx={
  sampleRate:rate,
  resume(){stats.resumes++;return Promise.resolve()},
  audioWorklet:mode==='absent'?null:{async addModule(){
   stats.modules++
   if(mode==='module')throw Error('Module load failed')
   if(mode==='stall')return new Promise(()=>{})
  }},
  createMediaStreamSource(s){
   assert.equal(s,input)
   if(mode==='source')throw Error('Invalid input')
   return stats.source=new Node()
  },
  createScriptProcessor(){return stats.script=new Node()},
 }
 const output={push:packet=>stats.packets.push(packet)}
 function record(open=async()=>output){
  return recordMicrophone(ctx,()=>{stats.opens++;return open()},(v,ms)=>stats.frames.push([v.length,ms]))
 }
 function send(id){
  const frame=new Int16Array(320).fill(id)
  frame[0]=0
  stats.worklet.port.onmessage({data:frame})
 }
 function script(){
  const samples=Float32Array.from({length:rate/10},(_,i)=>Math.sin(i*.03)/4)
  const out=new Float32Array(samples.length).fill(1)
  stats.script.onaudioprocess({inputBuffer:{getChannelData:()=>samples},outputBuffer:{getChannelData:()=>out}})
  assert.ok(out.every(x=>x===0),'never play the live input back')
 }
 return {stats,record,send,script,track,input,output,ctx}
}

test('keep leading words and the trailing 20 ms frame while the remote stream opens',async t=>{
 const f=fixture(t),opening=deferred()
 const r=f.record(()=>opening.promise)
 assert.equal(f.stats.resumes,1)
 assert.equal(f.stats.requests,1)
 await tick()
 assert.equal(f.stats.opens,0)
 for(let i=1;i<=9;i++)f.send(i)
 r.finish()
 assert.equal(f.stats.stops,1)
 assert.equal(f.stats.opens,1)
 assert.deepEqual(f.stats.packets,[])
 opening.resolve(f.output)
 assert.equal(await r.done,f.output)
 assert.deepEqual(f.stats.packets.map(p=>p.length),[640,640,640,640,320])
 const samples=f.stats.packets.flatMap(p=>Array.from(p))
 for(let i=0;i<9;i++)assert.equal(samples[i*320+1],i+1)
 assert.ok(f.stats.source.disconnected&&f.stats.worklet.disconnected)
 assert.equal(f.stats.worklet.port.onmessage,null)
})

test('permission granted after cancel releases every track without opening a turn',async t=>{
 const grant=deferred(),f=fixture(t,{grant})
 const r=f.record()
 r.cancel()
 await assert.rejects(r.done,/Cancelled/)
 grant.resolve(f.input)
 await tick()
 assert.equal(f.stats.stops,1)
 assert.equal(f.stats.opens,0)
})

test('cancel during startup discards buffered speech and does not finalize',async t=>{
 const f=fixture(t),opening=deferred()
 const r=f.record(()=>opening.promise)
 await tick()
 for(let i=0;i<8;i++)f.send(7)
 r.cancel()
 assert.equal(f.stats.stops,1)
 opening.resolve(f.output)
 await assert.rejects(r.done,/Cancelled/)
 assert.deepEqual(f.stats.packets,[])
})

for(const mode of ['absent','module','construction','processor','stall','no frames']){
 test('fallback preserves native-rate input when worklet fails at '+mode,async t=>{
  t.mock.timers.enable({apis:['setTimeout']})
  const f=fixture(t,{mode,rate:44100})
  const r=f.record()
  await tick()
  if(mode==='processor')f.stats.worklet.onprocessorerror()
  if(mode==='stall')t.mock.timers.tick(1200)
  if(mode==='no frames')t.mock.timers.tick(3000)
  await tick()
  f.script()
  r.finish()
  await r.done
  assert.deepEqual(f.stats.frames,[[320,20],[320,40],[320,60],[320,80],[320,100]])
  assert.deepEqual(f.stats.packets.map(p=>p.length),[640,640,320])
  assert.equal(f.stats.script.onaudioprocess,null)
  assert.equal(f.stats.stops,1)
 })
}

test('empty input and a stalled capture both release the microphone',async t=>{
 t.mock.timers.enable({apis:['setTimeout']})
 const f=fixture(t)
 const empty=f.record()
 await tick()
 f.send(0)
 empty.finish()
 await assert.rejects(empty.done,/No microphone signal/)
 const idle=f.record()
 await tick()
 f.send(8)
 t.mock.timers.tick(3000)
 await assert.rejects(idle.done,/audio stopped/)
 assert.equal(f.stats.modules,1)
 assert.equal(f.stats.stops,2)
})

test('source setup failure, processor failure and ended tracks each terminate cleanly',async t=>{
 const f=fixture(t,{mode:'source'})
 await assert.rejects(f.record().done,/Invalid input/)
 f.ctx.createMediaStreamSource=()=>({connect(){},disconnect(){}})
 const a=f.record()
 await tick()
 f.send(42)
 f.stats.worklet.onprocessorerror()
 await assert.rejects(a.done,/processing stopped/)
 const b=f.record()
 await tick()
 f.track.onended()
 await assert.rejects(b.done,/disconnected/)
 assert.equal(f.stats.stops,3)
})

test('an unavailable server stops capture before a single final commit',async t=>{
 const f=fixture(t)
 const r=f.record(async()=>{throw Error('Unavailable')})
 await tick()
 f.send(17)
 await assert.rejects(r.done,/Unavailable/)
 assert.equal(f.stats.stops,1)
 assert.equal(f.stats.packets.length,0)
})

test('endpoint waits for voiced input, complete pauses and up-to-date audio',()=>{
 const p={voiced:true,quiet:800,audioMs:2400,transcript:'my keys are in the green bag'}
 assert.equal(atEndpoint(p,800,2480),true)
 assert.equal(atEndpoint({...p,voiced:false,quiet:9000},800,2480),false)
 assert.equal(atEndpoint({...p,quiet:480},800,2480),false)
 assert.equal(atEndpoint(p,800,3200),false)
 assert.equal(atEndpoint(p,0,2480),false)
 assert.equal(atEndpoint({...p,transcript:''},800,2480),false)
 assert.equal(atEndpoint({...p,transcript:'',quiet:1200},800,2480),true)
 assert.equal(atEndpoint({...p,transcript:'',quiet:1200},1600,2480),false)
})

test('warm mic session reuses getUserMedia across turns and releases cleanly',async t=>{
 const f=fixture(t)
 let liveState=false
 const session=createMicSession(f.ctx,live=>{liveState=live})
 const r1=recordMicrophone(f.ctx,async()=>f.output,()=>{},{session})
 await tick()
 f.send(1);f.send(2)
 r1.finish()
 await r1.done
 assert.equal(f.stats.requests,1)
 assert.equal(f.stats.stops,0)
 assert.equal(liveState,true)
 assert.equal(session.live,true)
 // Frames arriving while idle between turns are dropped cleanly.
 f.send(99)
 const beforePackets=f.stats.packets.length
 const r2=recordMicrophone(f.ctx,async()=>f.output,()=>{},{session})
 await tick()
 f.send(3);f.send(4)
 r2.finish()
 await r2.done
 assert.equal(f.stats.requests,1)
 assert.equal(f.stats.stops,0)
 assert.equal(f.stats.packets.length,beforePackets+1)
 session.release()
 assert.equal(f.stats.stops,1)
 assert.equal(liveState,false)
 assert.equal(session.live,false)
})
