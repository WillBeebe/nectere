import {signal} from './signal.js'
import {SpeechPCM,pcm16} from './pcm.js'

const $=id=>document.getElementById(id)
// Fari exposes these two CSS properties as tokens until faric supports them directly.
$('visual').style.maskImage='var(--mask-image)'
for(const id of ['words','hint','privacy']) $(id).style.textWrap='var(--text-wrap, wrap)'
const wave=signal($('visual'))
const minds=['atlas','lumen','nova'], cards={}
const label=id=>id[0].toUpperCase()+id.slice(1)
const now=()=>performance.now()
const ms=value=>Number.isFinite(value)?Math.round(value)+' ms':'—'
const formatUs=v=>v<1000?v+' µs':(v/1000).toFixed(1)+' ms'
const op={save:'Remembered',known:'Already known',where:'Located',what:'Recall',who:'Recall',history:'History',confirm:'Checking',why:'Source',cancel:'Skipped',unknown:'Uncertain',imagine:'What if',clarify:'Clarify',undo:'Undone',decline:'Declined',recap:'Recall'}
const icon=name=>{
 const svg=document.createElementNS('http://www.w3.org/2000/svg','svg')
 const use=document.createElementNS(svg.namespaceURI,'use')
 use.setAttribute('href','#'+name);svg.append(use);return svg
}
const element=(tag,text='',cls='')=>{
 const n=document.createElement(tag);n.textContent=text;n.className=cls;return n
}
function hint(text,warn=false){$('hint').textContent=text;$('hint').classList.toggle('warn',warn)}
const initial=$('words').cloneNode(true)
function caption(text){
 if(!text){$('words').replaceWith(initial.cloneNode(true));return}
 $('words').className=text.length>92?'live long':'live'
 $('words').textContent=text.length>180?'…'+text.slice(-179):text
}
async function request(path,room,body,headers={}){
 const response=await fetch('./'+path,{method:'POST',headers:{'X-Continuum':'1','X-Room':room||'',...headers},body,keepalive:path==='close'})
 if(!response.ok)throw Error((await response.text()).trim().slice(0,165))
 return path==='speak'?response.arrayBuffer():response.json()
}
async function openLab(){
 const {room,model}=await request('open')
 $('model').textContent=model.slice(0,8)
 return {room,model,selected:[...minds],counts:{atlas:0,lumen:0,nova:0},turns:[]}
}
let personal,lab,example,ctx,ready=false,task=null,lastSample=null
function controls(){
 const active=Boolean(task)
 $('actions').hidden=false
 $('example').hidden=$('chain').hidden=$('create').hidden=active
 $('interrupt').hidden=task?.phase!=='record'
 $('talk').disabled=!ready
 for(const id of ['example','chain','create','reset','generate','filebtn'])$(id).disabled=active||!ready
 $('return').hidden=lab!==example||active||!example
 $('wav').disabled=!lastSample
 $('studio').hidden=active||$('create').getAttribute('aria-pressed')!=='true'
 const action=task?.phase==='record'?'Finish turn':active?'Stop':'Start talking'
 $('talk').replaceChildren(icon(active?'stop':'mic'),action)
 $('talk').classList.toggle('active',active)
 for(const id of minds){
  cards[id].select.disabled=active
  cards[id].play.disabled=active||!cards[id].response
 }
}
function choose(targets){
 for(const id of minds){
  const c=cards[id],on=targets.includes(id)
  c.container.classList.toggle('unselected',!on)
  c.select.setAttribute('aria-pressed',String(on))
  c.count.textContent=lab.counts[id]+' '+(lab.counts[id]===1?'fact':'facts')
 }
}
function prepare(targets){
 choose(targets)
 for(const id of minds){
  const c=cards[id],on=targets.includes(id)
  c.response=null;c.play.disabled=true
  c.container.classList.remove('reacting')
  c.text.classList.add('waiting')
  c.text.textContent=on?(task?'Listening…':'Waiting for speech'):'Sitting this turn out'
  c.tag.textContent=on?'Ready':'Paused';c.cost.textContent='';c.cost.title=''
 }
}
function show(reactions,final){
 for(const r of reactions||[]){
  const c=cards[r.mind]
  c.text.textContent=r.answer
  c.text.classList.remove('waiting')
  c.tag.textContent=final?(op[r.op]||label(r.op)):r.op==='unknown'?'Listening':'Tentative'
  c.cost.textContent=formatUs(r.us)
  c.cost.title='Graph and intent time only'+(r.score?' · intent score '+Math.round(100*r.score)+'%':'')
  c.container.classList.toggle('reacting',!final)
  if(final){
   lab.counts[r.mind]=r.count
   c.count.textContent=r.count+' '+(r.count===1?'fact':'facts')
   c.response=r;c.play.disabled=!!task
  }
 }
}
function buildCards(){
 for(const id of minds){
  const container=element('article','',id),head=element('div','','head'),select=element('button')
  const name=element('div'),count=element('small','0 facts')
  name.append(element('strong',label(id)),count)
  select.append(element('span','','planet'),name,icon('check'))
  select.setAttribute('aria-label','Include '+label(id))
  select.setAttribute('aria-pressed','true')
  select.onclick=()=>{
   if(!lab||task)return
   const chosen=lab.selected
   if(chosen.length===1&&chosen[0]===id){hint('Select another mind before pausing the last one.',true);return}
   lab.selected=minds.filter(m=>m===id?!chosen.includes(m):chosen.includes(m))
   prepare(lab.selected);caption('')
   $('timing').hidden=true
   $('words').querySelector('em').textContent=lab.selected.length===3?'three minds':lab.selected.map(label).join(' & ')
   hint('Only '+lab.selected.map(label).join(' and ')+' will hear the next turn.')
  }
  head.append(select)
  const text=element('div','Waiting for speech','answer waiting')
  const sub=element('div','','sub'),tag=element('b','Ready'),cost=element('code')
  const play=element('button');play.append(icon('voiceIcon'));play.setAttribute('aria-label','Hear '+label(id))
  play.onclick=()=>run(async job=>{await replyVoice(job,cards[id].response);hint('Played '+label(id)+'’s last answer.')})
  sub.append(tag,cost,play)
  container.append(head,text,sub)
  $('cards').append(container)
  cards[id]={container,count,text,tag,cost,select,play}
 }
}
function timings(turn){
 $('timing').hidden=false
 $('first').textContent=ms(turn.firstWords)
 $('idea').textContent=ms(turn.firstMeaning)
 $('delayMs').textContent=ms(turn.finalDelay)
 $('soundMs').textContent=ms(turn.voiceDelay)
}
function renderLog(){
 $('history').hidden=!lab.turns.length
 $('rows').replaceChildren()
 for(const turn of lab.turns.slice(-40).reverse()){
  const row=element('details')
  const summary=element('summary',turn.text)
  summary.append(element('span',turn.targets.map(label).join(' / ')+' · '+ms(turn.finalDelay)))
  const list=element('ol')
  for(const rev of turn.revisions){
   const item=element('li')
   item.append(element('code','+'+ms(rev.at)),(rev.final?'Final · ':'')+rev.text)
   for(const r of rev.reactions)item.append(element('small',label(r.mind)+' · '+r.answer+' · '+formatUs(r.us)))
   list.append(item)
  }
  row.append(summary,list);$('rows').append(row)
 }
}
function restore(){
 prepare(lab.selected)
 const latest=lab.turns.at(-1)
 caption(latest?.text)
 if(!latest&&lab.selected.length<3)$('words').querySelector('em').textContent=lab.selected.map(label).join(' & ')
 if(latest){timings(latest);show(latest.revisions.at(-1).reactions,true)}
 else $('timing').hidden=true
 $('listeners').textContent=lab===example?lab.title:'Listening panel'
 renderLog();controls()
}
function cancel(){
 const job=task
 if(!job)return
 job.cancelled=true
 job.mic?.()
 job.player?.stop()
 job.bail?.(new Error('Cancelled'))
}
function check(job){if(job.cancelled)throw Error('Cancelled')}
function audioContext(){
 try{return new AudioContext({sampleRate:16000})}
 catch(err){
  if(err.name!=='NotSupportedError'&&err.name!=='RangeError')throw err
  return new AudioContext()
 }
}
async function run(fn){
 if(task||!ready)return
 const job=task={phase:'starting'}
 controls()
 try{
  ctx??=audioContext()
  await ctx.resume()
  check(job);await fn(job)
 }catch(err){
  if(job.cancelled)hint('Stopped. Only completed turns stay in the log.')
  else if(err.name==='NotAllowedError')hint('Allow microphone access in this browser or try Run example.',true)
  else if(err.name==='NotFoundError')hint('No microphone found. Make audio or run the example instead.',true)
  else hint(err.message||'Audio unavailable. Try again.',true)
 }finally{
  job.mic?.()
  if(job.stream)await request('cancel',job.room,null,{'X-Stream':job.stream}).catch(()=>{})
  task=null;wave.idle();restore()
 }
}
async function speak(text,mind,natural,saveInput=false){
 const trimmed=Array.from(text).slice(0,300).join('')
 const bytes=await request('speak',lab.room,JSON.stringify({text:trimmed,mind,natural}),{'Content-Type':'application/json'})
 if(saveInput)lastSample=new Blob([bytes],{type:'audio/wav'})
 return ctx.decodeAudioData(bytes)
}
function playback(job,audio){
 const player=ctx.createBufferSource()
 player.buffer=audio;player.connect(ctx.destination);job.player=player
 const end=new Promise(resolve=>{player.onended=()=>{if(job.player===player)job.player=null;resolve()}})
 player.start()
 return end
}
async function replyVoice(job,r,turn){
 if(!r)return
 job.phase='playback';controls()
 hint(label(r.mind)+' is answering…')
 const buf=await speak(r.answer,r.mind,$('voice').value==='natural')
 check(job)
 const end=playback(job,buf)
 if(turn&&turn.voiceDelay==null){
  const pcm=buf.getChannelData(0)
  const onset=pcm.findIndex(x=>Math.abs(x)>.01)
  if(onset>=0)turn.voiceDelay=Math.round(now()-job.started-turn.speechEnd+1000*onset/buf.sampleRate)
  timings(turn)
 }
 const card=cards[r.mind].container
 card.classList.add('speaking')
 try{await end}finally{card.classList.remove('speaking')}
 check(job)
}

// Serialize packets to preserve the recognizer's sample order. A complete
// hypothesis replaces the preceding one. Only /finish can change a graph.
async function startTurn(job,targets,source){
 job.room=lab.room;job.phase='starting'
 prepare(targets);controls();caption('Listening…');hint(source)
 $('timing').hidden=true
 const {stream}=await request('start',job.room,null,{'X-Targets':targets.join(',')})
 job.stream=stream;check(job)
 job.started=now()
 const turn={source,targets:[...targets],recordedAt:new Date().toISOString(),revisions:[],packets:[],pauseMs:Number($('delay').value)}
 let seq=0,previous='',chain=Promise.resolve(),failed=null,sealed=false
 async function send(data,final){
  check(job)
  if(failed)throw failed
  // Under load, later audio may already be queued by the time VAD declares
  // a boundary. Keep the completed turn independent of the next sentence.
  if(sealed&&!final)return
  const sent=now()
  const p=await request(final?'finish':'chunk',job.room,data,{'X-Stream':stream,'X-Sequence':String(seq++)})
  const at=Math.round(now()-job.started)
  if(final)job.stream=null
  if(!final)check(job)
  if(p.voiced)turn.speechEnd=Math.max(0,p.audioMs-p.quiet)
  turn.packets.push({at,rtt:Math.round(now()-sent),audioMs:p.audioMs,recognitionUs:p.recognitionUs,quiet:p.quiet,final})
  if(p.transcript!==previous||final){
   previous=p.transcript
   if(!p.transcript){if(final)throw Error('No speech detected. Check the microphone or try a different clip.');caption('Listening…');prepare(targets);return}
   turn.firstWords??=at
   if(p.reactions?.some(r=>!['unknown','clarify'].includes(r.op)))turn.firstMeaning??=at
   turn.revisions.push({at,text:p.transcript,final,panelUs:p.panelUs,reactions:p.reactions||[]})
   caption(p.transcript);show(p.reactions,final)
   if(!final)hint('Tentative · '+source+' · '+targets.length+' listening')
   if(final){
    turn.text=p.transcript;turn.finalDelay=Math.round(at-turn.speechEnd)
    lab.turns.push(turn);timings(turn);renderLog()
   }
  }
  if(!final&&p.voiced&&p.quiet>=turn.pauseMs&&job.phase==='record'){
   sealed=true
   job.finish()
  }
 }
 // Send each 80 ms packet immediately when possible. If a request is still
 // in flight, batch only unsent audio. Keep mic batches within the pause
 // window so an old queue can be dropped as soon as a boundary is detected.
 const batchLimit=16*(source==='Microphone'?Math.min(turn.pauseMs,320):960)
 let queued=null
 return {
  push(data){
   if(sealed||failed)return
   if(queued&&queued.length+data.length<=batchLimit){
    queued.parts.push(data);queued.length+=data.length
    return
   }
   const block=queued={parts:[data],length:data.length}
   chain=chain.then(()=>{
    if(queued===block)queued=null
    if(block.parts.length===1)return send(data,false)
    const joined=new Int16Array(block.length)
    let offset=0
    for(const part of block.parts){joined.set(part,offset);offset+=part.length}
    return send(joined,false)
   }).catch(e=>{failed??=e;job.bail?.(e)})
  },
  async end(){
   await chain
   check(job)
   await send(new Int16Array(),true)
   check(job)
   return turn
  }
 }
}
async function answer(job,turn,mode){
 wave.idle()
 const replies=turn.revisions.at(-1).reactions
 if(mode==='first')await replyVoice(job,replies[0],turn)
 if(mode==='all')for(const r of replies)await replyVoice(job,r,turn)
 hint('Final · '+turn.revisions.length+' transcript '+(turn.revisions.length===1?'version':'versions')+' · graph times shown per mind')
}

async function microphone(job){
 if(!navigator.mediaDevices?.getUserMedia)throw Error('Microphone unavailable. Open the lab over HTTPS or use an example.')
 if(!microphone.loaded){await ctx.audioWorklet.addModule('./mic.js');microphone.loaded=true}
 do{
  check(job);hint('Opening microphone…')
  const input=await navigator.mediaDevices.getUserMedia({audio:{channelCount:1,echoCancellation:true,noiseSuppression:true,autoGainControl:true}})
  let src,node
  job.mic=()=>{
   job.mic=null
   input.getTracks().forEach(t=>t.stop())
   if(node)node.port.onmessage=null
   src?.disconnect();node?.disconnect()
  }
  check(job)
  src=ctx.createMediaStreamSource(input)
  node=new AudioWorkletNode(ctx,'pcm')
  const out=await startTurn(job,lab.selected,'Microphone')
  let count=0,group=new Int16Array(1280),pos=0
  job.phase='record';controls();hint('Listening · pause to send or press Finish turn')
  await new Promise((resolve,reject)=>{
   job.bail=reject
   job.finish=()=>{
    if(job.phase!=='record')return
    job.phase='ending';controls();job.mic()
    if(!count){reject(Error('Wait for the microphone to open before finishing.'));return}
    if(pos)out.push(group.slice(0,pos))
    resolve()
   }
   node.port.onmessage=({data})=>{
    if(job.phase!=='record')return
    if(!count)job.started=now()-20
    count++
    wave.feed(data);group.set(data,pos);pos+=data.length
    if(pos===1280){out.push(group);group=new Int16Array(1280);pos=0}
    if(count===2996)job.finish()
   }
   src.connect(node);node.connect(ctx.destination)
  })
  job.bail=null
  const turn=await out.end()
  await answer(job,turn,$('speaker').value)
 }while($('auto').checked&&!job.cancelled)
}

// All generated, uploaded and demo audio is clocked at its actual duration.
// Even the last word goes through recognition. No input text goes to React.
async function clip(job,buffer,targets,source,mode){
 check(job)
 if(buffer.duration>59||buffer.duration<.1)throw Error('Choose a clip between 0.1 and 59 seconds.')
 const out=await startTurn(job,targets,source)
 const length=Math.ceil(buffer.length*16000/buffer.sampleRate)
 const pcm=new Int16Array(Math.ceil(length/1280)*1280)
 let pos=0
 const mono=new Float32Array(buffer.length)
 for(let ch=0;ch<buffer.numberOfChannels;ch++){
  const samples=buffer.getChannelData(ch)
  for(let i=0;i<samples.length;i++)mono[i]+=samples[i]/buffer.numberOfChannels
 }
 new SpeechPCM(buffer.sampleRate,v=>{pcm[pos++]=pcm16(v)}).push(mono)
 job.phase='playing';controls()
 const done=playback(job,buffer)
 job.started=now()
 for(let i=0;i<pcm.length;i+=1280){
  await new Promise(r=>setTimeout(r,Math.max(0,job.started+(i+1280)/16-now())))
  check(job)
  const chunk=pcm.slice(i,i+1280)
  for(let n=0;n<1280;n+=320)wave.feed(chunk.subarray(n,n+320))
  out.push(chunk)
 }
 await done
 const turn=await out.end()
 await answer(job,turn,mode)
}
async function demo(job,chain=false){
 hint('Preparing the three-turn example…')
 if(!example)example=await openLab()
 else{await request('reset',example.room);example.turns=[];example.counts={atlas:0,lumen:0,nova:0}}
 example.title=chain?'Follow the keys':'Example panel'
 example.selected=[...minds]
 check(job);lab=example;restore()
 const steps=chain?[
  ['sample0',['atlas','lumen'],'Atlas and Lumen hear where the keys are'],
  ['car',['atlas'],'Only Atlas hears where the bag is']
 ]:[
  ['sample0',['atlas'],'Only Atlas hears this fact'],
  ['sample1',['lumen'],'Only Lumen hears this fact']
 ]
 steps.push(['sample2',minds,'All three hear the same question'])
 for(const [i,[file,targets,title]] of steps.entries()){
  const response=await fetch('./'+file+'.wav')
  if(!response.ok)throw Error('Example audio unavailable. Please try again.')
  const buf=await ctx.decodeAudioData(await response.arrayBuffer())
  const last=i===steps.length-1
  const mode=last&&$('speaker').value!=='off'?'all':'off'
  await clip(job,buf,targets,(i+1)+' of '+steps.length+' · '+title,mode)
  if(!last)await new Promise(r=>setTimeout(r,490))
  check(job)
 }
 hint(chain?'Atlas heard both clues. Lumen heard one. Nova heard only the question. Try “How do you know?”':'Same question, different memories. Nova never heard either fact.')
}
$('talk').onclick=()=>{if(task?.phase==='record')task.finish();else if(task)cancel();else run(microphone)}
$('interrupt').onclick=cancel
$('example').onclick=()=>run(demo)
$('chain').onclick=()=>run(job=>demo(job,true))
$('return').onclick=()=>{lab=personal;restore();hint('Back in your original test session.')}
$('create').onclick=()=>{
 const on=$('create').getAttribute('aria-pressed')!=='true'
 $('create').setAttribute('aria-pressed',String(on));controls()
 if(on){$('line').focus();hint('Synthesize a sentence or open an audio clip up to 59 seconds.')}
 else hint('Choose who listens and start talking.')
}
$('studio').onsubmit=e=>{
 e.preventDefault()
 const text=$('line').value.trim(),mind=$('reader').value
 if(text)run(async job=>{
  lastSample=null
  hint('Generating speech…')
  const buffer=await speak(text,mind,true,true)
  await clip(job,buffer,lab.selected,'Synthetic · '+label(mind),$('speaker').value)
 })
}
function download(blob,name){
 const url=URL.createObjectURL(blob)
 const a=element('a');a.href=url;a.download=name;a.click()
 setTimeout(()=>URL.revokeObjectURL(url),1000)
}
$('wav').onclick=()=>{if(lastSample)download(lastSample,'cogitamus-input-'+Date.now()+'.wav')}
$('filebtn').onclick=()=>$('file').click()
$('file').onchange=()=>{
 const file=$('file').files[0];$('file').value=''
 if(!file)return
 if(file.size>16*1024*1024){hint('Please choose a file smaller than 16 MB.',true);return}
 run(async job=>{
  const buffer=await ctx.decodeAudioData(await file.arrayBuffer())
  await clip(job,buffer,lab.selected,'Uploaded clip',$('speaker').value)
 })
}
$('reset').onclick=()=>{$('clear').returnValue='';$('clear').showModal()}
$('clear').onclose=async()=>{
 if($('clear').returnValue!=='reset'||task)return
 try{
  const counts=await request('reset',lab.room)
  lastSample=null;lab.counts=counts;lab.turns=[];lab.selected=[...minds];restore();hint('Test memories cleared.')
 }catch(err){hint(err.message,true)}
}
$('export').onclick=()=>{
 const payload={model:lab.model,source:lab===example?'example':'lab',timing:'Milliseconds from input start. Delays from end of VAD speech, voice to scheduled onset. Worker times in microseconds.',turns:lab.turns}
 download(new Blob([JSON.stringify(payload,null,2)],{type:'application/json'}),'cogitamus-'+Date.now()+'.json')
}
$('delay').onchange=()=>{if(!task)hint('Microphone pause set to '+$('delay').value+' ms. A longer pause gives you more time to correct yourself.')}
document.addEventListener('keydown',e=>{if(e.key==='Escape')cancel()})
document.addEventListener('visibilitychange',()=>{if(document.hidden)cancel()})
addEventListener('pagehide',event=>{
 cancel()
 if(!event.persisted)for(const room of [personal?.room,example?.room])if(room)request('close',room).catch(()=>{})
})
async function boot(){
 buildCards();controls()
 try{
  lab=personal=await openLab()
  while(!(await (await fetch('./status')).json()).ready){
   hint('Warming up the speech models…')
   await new Promise(r=>setTimeout(r,1400))
  }
  ready=true;$('local').textContent='Speech ready';$('local').classList.add('ready')
  hint('Speak once and compare what each mind understands.')
  restore()
 }catch(err){hint('Could not connect to the lab. Reload to try again.',true)}
}
boot()
