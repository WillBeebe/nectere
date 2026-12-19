import {orb} from './orb.js'
const $=id=>document.getElementById(id)
const el=(tag,cls,content)=>{
 const n=document.createElement(tag)
 if(cls)n.className=cls
 if(content)n.textContent=content
 return n
}
const icon=id=>{
 const svg=document.createElementNS('http://www.w3.org/2000/svg','svg')
 const use=document.createElementNS(svg.namespaceURI,'use')
 use.setAttribute('href','#'+id)
 svg.append(use)
 return svg
}
const action=(text,cb,symbol)=>{
 const btn=el('button','',text)
 if(symbol)btn.append(icon(symbol))
 btn.onclick=cb
 return btn
}
const cap=id=>id[0].toUpperCase()+id.slice(1)
const power=orb($('orb')), entry=$('text'), mic=$('record'), log=$('log')
const session=crypto.randomUUID(), threads={atlas:[],lumen:[]}
let mind='atlas', busy=false, sound=true, loop=false, capture=null, playing=null, context=null, epoch=0, state=null, phase=''
const other=()=>mind==='atlas'?'lumen':'atlas'
const mobile=()=>matchMedia('(max-width:960px)').matches
function note(text=''){$('notice').textContent=text}
function status(label=''){
 phase=label
 $('status').textContent=label||(!state?'Connecting':state.voice?'On this Mac':'Voice warming up')
 document.body.dataset.active=Boolean(label)
 const stop=Boolean(capture||playing||loop)
 mic.replaceChildren(icon(stop?'square':'mic'),el('span','',capture?'Finish':stop?'Stop':'Talk'))
 mic.disabled=busy&&!stop
 $('demo').disabled=busy||Boolean(capture)
 $('demo').querySelector('span').textContent=playing?.demo?'Stop':'Example'
 $('send').disabled=!entry.value.trim()||busy||Boolean(capture)
 for(const id of ['new','lumen','atlas'])$(id).disabled=busy||!!capture
 for(const btn of $('examples').children)btn.disabled=busy||!!capture
}
async function post(path,data,raw=false){
 const res=await fetch(path,{method:'POST',headers:{'Content-Type':raw?'application/octet-stream':'application/json','X-Continuum':'1'},body:raw?data:JSON.stringify(data)})
 if(!res.ok)throw Error((await res.text()).trim().slice(0,180))
 return path==='/speak'?res.arrayBuffer():res.json()
}
const api=(action,data={})=>post('/api',{action,mind,session,...data})
function panel(show){
 $('panel').hidden=!show
 $('toggle').setAttribute('aria-expanded',String(show))
 $('stage').inert=show&&mobile()
}
function update(p){
 state=p
 $('count').textContent=p.facts.length
 $('explain').textContent='Only selected facts go to '+cap(other())+'. Each copy stays there until you update or remove it.'
 $('models').textContent='Frozen model '+p.model.slice(0,8)+' · '+(p.chat?'4B chat ready':'4B chat offline')
 $('cards').replaceChildren()
 if(!p.facts.length)$('cards').append(el('p','','No saved memories yet. Try telling '+cap(mind)+' where you left something.'))
 for(const fact of p.facts){
  const item=el('article')
  const source=fact.from?'Taught by '+cap(fact.from):'From you'
  const time=new Date(fact.at*1000).toLocaleString(undefined,{month:'short',day:'numeric',hour:'numeric',minute:'2-digit'})
  item.append(el('small','',source+' · '+time),el('div','',fact.line))
  const row=el('div','row')
  if(fact.from){
   const stamp=el('span','','Fari verified on arrival')
   stamp.title=fact.proof
   row.append(stamp)
  }else{
   const teach=action('Teach '+cap(other()),async()=>{
    if(busy||capture)return
    const to=cap(other())
    if(!await confirmAction('Teach '+to+'?',fact.line+'. Only this fact goes to '+to+'. Your conversation stays here.','Teach'))return
    try{
     teach.disabled=true
     const {receipt}=await api('teach',{id:fact.id})
     teach.textContent='Taught '+cap(receipt.to)+' ✓'
     teach.title='Fari delivery '+receipt.root
    }catch(err){teach.disabled=false;await confirmAction('Memory kept separate',err.message,'Close',true)}
   },'go')
   row.append(teach)
  }
  const drop=action('',async()=>{
   if(busy||capture)return
   if(!await confirmAction('Remove this memory?',fact.line+'. This also removes earlier versions here and clears this conversation. Copies in the other mind stay there.','Remove'))return
   try{update(await api('remove',{id:fact.id}));threads[mind]=[];render()}catch(err){note(err.message)}
  },'trash')
  drop.className='remove'
  drop.setAttribute('aria-label','Remove '+fact.line)
  row.append(drop);item.append(row);$('cards').append(item)
 }
 status(phase)
}
function confirmAction(title,body,cta,close=false){
 const dialog=$('confirm')
 dialog.querySelector('h2').textContent=title
 dialog.querySelector('p').textContent=body
 $('approve').textContent=cta;$('cancel').hidden=close
 dialog.returnValue=''
 dialog.showModal()
 return new Promise(resolve=>{
  $('cancel').onclick=()=>dialog.close()
  $('approve').onclick=()=>dialog.close('yes')
  dialog.onclose=()=>resolve(dialog.returnValue==='yes')
 })
}
const opNames={save:'Remembered',known:'In memory',unknown:'No matching memory',confirm:'Check this',imagine:'Simulation · unsaved',why:'Sources',history:'History',chat:'Local 4B',undo:'Undo',clarify:'Clarification',decline:'Skipped',cancel:'Skipped',forget:'Memory controls'}
function render(){
 const thread=threads[mind]
 log.hidden=!thread.length;$('intro').hidden=$('examples').hidden=!!thread.length
 log.replaceChildren()
 for(const msg of thread){
  const item=el('article',msg.user?'user':'assistant')
  if(msg.user){item.textContent=msg.user;log.append(item);continue}
  const meta=el('div','by')
  const listen=action('',()=>{if(!busy&&!capture){stop();play(msg.answer,epoch)}},'play')
  listen.setAttribute('aria-label','Replay reply')
  meta.append(el('span','marble'),cap(mind),el('small','',opNames[msg.op]||'Memory'),listen)
  if(msg.score)meta.title='Intent score '+Math.round(msg.score*100)+'% · '+msg.ms.toFixed(2)+' ms before speech'
  item.append(meta,el('div','',msg.answer))
  if(msg.op==='confirm'&&msg===thread.at(-1)){
   const choices=el('div','row')
   for(const word of ['Yes','No'])choices.append(action(word,()=>send(word)))
   item.append(choices)
  }
  if(msg.evidence?.length&&msg.op!=='imagine'){
   const proof=el('div','row')
   const steps=msg.evidence.map(f=>f.from?cap(f.from):'You')
   proof.append(action(steps.length+' '+(steps.length===1?'fact':'facts')+' · '+[...new Set(steps)].join(' + '),()=>panel(true),'memory'))
   item.append(proof)
  }
  log.append(item)
 }
 log.scrollTop=log.scrollHeight
}
async function refresh(){
 const id=mind
 try{
  const data=await api('state')
  if(id===mind&&!busy)update(data)
  if(!data.voice||!data.chat)setTimeout(refresh,9000)
 }catch{note('Could not reach the preview. Check that it’s running on this Mac.')}
}
async function choose(id){
 if(busy||capture||id===mind)return
 stop();mind=id;entry.value='';note()
 state=null;document.body.dataset.mind=id
 for(const key of ['atlas','lumen'])$(key).setAttribute('aria-pressed',String(id===key))
 for(const n of document.querySelectorAll('.name'))n.textContent=cap(id)
 entry.placeholder='Message '+cap(id)
 $('cards').replaceChildren();$('count').textContent='–'
 if(mobile())panel(false)
 render();status();await refresh()
}
function unmute(){
 context??=new AudioContext()
 return context.resume()
}
function closeMic(){
 const c=capture;capture=null
 if(!c)return
 if(c.node){c.node.port.onmessage=null;c.node.disconnect()}
 c.stream?.getTracks().forEach(t=>t.stop())
 c.audio?.close()
 power(0)
}
function stop(){
 epoch++;loop=false;closeMic()
 if(playing?.source)playing.source.stop()
 if(playing?.demo)note()
 playing=null;power(0);status()
}
$('demo').onclick=()=>{
 const active=playing?.demo;stop()
 if(!active)play('',epoch,true)
}
async function play(text,ticket,demo=false){
 if((!sound&&!demo)||ticket!==epoch)return
 const handle={demo};playing=handle;status('Preparing voice')
 try{
  await unmute()
  const wav=demo?await (await fetch('/passport.mp3')).arrayBuffer():await post('/speak',{text,mind})
  const buf=await context.decodeAudioData(wav)
  if(ticket!==epoch)return
  status(demo?'Synthetic conversation · 1:05':'Speaking')
  if(demo)note('Atlas shares one fact between the two passport questions.')
  const src=context.createBufferSource()
  handle.source=src;src.buffer=buf;src.connect(context.destination)
  power(.7)
  await new Promise(resolve=>{src.onended=resolve;src.start()})
 }catch{if(ticket===epoch){loop=false;note('Voice unavailable. You can still read the reply.')}}
 finally{if(ticket===epoch){if(demo)note();playing=null;power(0);status()}}
}
async function send(text,spoken=false){
 text=text.trim()
 if(!text||busy||capture)return
 if(!spoken)stop()
 const ticket=epoch
 if(sound)unmute().catch(()=>{})
 entry.value='';note();busy=true;status('Thinking')
 const thread=threads[mind]
 thread.push({user:text});render()
 let say=''
 try{
  const had=state?.facts.length||0
  const p=await api('turn',{text})
  thread.push({...p.reply,ms:p.ms});update(p);say=p.reply.answer
  if(p.facts.length&&!had&&!mobile())panel(true)
 }catch(err){note(err.message);thread.pop();entry.value=text;loop=false}
 finally{busy=false;render();status()}
 if(say&&ticket===epoch&&sound)await play(say,ticket)
 if(loop&&ticket===epoch)start()
}
async function finish(){
 const c=capture,ticket=epoch
 if(!c)return
 closeMic()
 if(c.frames.length<5||!c.heard){loop=false;note('I didn’t hear speech. Press Talk and try again.');status();return}
 busy=true;status('Transcribing')
 let text=''
 try{
  const audio=new Int16Array(c.frames.length*320)
  c.frames.forEach((f,i)=>audio.set(f,320*i))
  const res=await post('/listen',audio.buffer,true)
  text=res.text
 }catch(err){note(err.message)}
 finally{busy=false;status()}
 if(ticket!==epoch)return
 if(!text){loop=false;note('No speech recognized. Try again or type below.');status();return}
 if($('review').checked){entry.value=text;entry.focus();note('Check the transcript, then send.');status();return}
 await send(text,true)
}
async function start(){
 if(busy||capture)return
 const ticket=epoch,c={frames:[],heard:0,quiet:0}
 capture=c;note();status('Opening microphone')
 try{
  if(!navigator.mediaDevices?.getUserMedia)throw Error()
  c.audio=new AudioContext({sampleRate:16000})
  if(c.audio.sampleRate!==16000)throw Error()
  await c.audio.resume()
  await c.audio.audioWorklet.addModule('/mic.js')
  if(ticket!==epoch||capture!==c)return
  const stream=await navigator.mediaDevices.getUserMedia({audio:{channelCount:1,echoCancellation:true,noiseSuppression:true,autoGainControl:true}})
  if(ticket!==epoch||capture!==c){stream.getTracks().forEach(t=>t.stop());return}
  c.stream=stream
  const src=c.audio.createMediaStreamSource(stream)
  const node=c.node=new AudioWorkletNode(c.audio,'pcm')
  node.port.onmessage=({data})=>{
   if(capture!==c)return
   c.frames.push(data)
   let total=0
   for(const v of data)total+=v*v
   const rms=Math.sqrt(total/data.length)
   power(Math.min(1,rms/2000))
   if(rms>290){c.heard++;c.quiet=0}else c.quiet++
   if(c.heard>=5&&c.quiet>=47||c.frames.length>=2990||!c.heard&&c.quiet>=700)finish()
  }
  src.connect(node);node.connect(c.audio.destination)
  status('Listening · pause to send')
 }catch(err){
  if(capture===c){
   stop()
   note(err.name==='NotAllowedError'?'Microphone blocked. Allow access for this page or type below.':'No microphone available. Try a recent browser on this Mac or type below.')
  }
 }
}
$('composer').onsubmit=e=>{e.preventDefault();send(entry.value)}
entry.oninput=()=>status(phase)
$('toggle').onclick=()=>panel($('panel').hidden)
$('hide').onclick=()=>panel(false)
$('atlas').onclick=()=>choose('atlas')
$('lumen').onclick=()=>choose('lumen')
$('volume').onclick=()=>{
 sound=!sound
 if(!sound&&playing)stop()
 $('volume').setAttribute('aria-pressed',String(sound))
 $('volume').replaceChildren(icon(sound?'sound':'mute'))
}
$('new').onclick=async()=>{
 if(busy||capture)return
 stop()
 if(threads[mind].length&&!await confirmAction('Start over with '+cap(mind)+'?','Clear this conversation and keep saved memories.','New conversation'))return
 try{update(await api('new'));threads[mind]=[];entry.value='';note();render();status()}catch(err){note(err.message)}
}
mic.onclick=()=>{
 if(capture){finish();return}
 if(playing||loop){stop();return}
 loop=$('continuous').checked
 if(sound)unmute().catch(()=>{})
 start()
}
$('continuous').onchange=()=>{
 if($('continuous').checked)$('review').checked=false
 else loop=false
}
$('review').onchange=()=>{if($('review').checked){$('continuous').checked=false;loop=false}}
for(const btn of $('examples').children)btn.onclick=()=>send(btn.textContent)
document.addEventListener('keydown',e=>{if(e.key==='Escape'&&!$('confirm').open){stop();if(mobile())panel(false)}})
window.addEventListener('resize',()=>panel(!$('panel').hidden))
window.addEventListener('pagehide',stop)
document.addEventListener('visibilitychange',()=>{if(document.hidden)stop()})
window.addEventListener('focus',()=>{if(!busy&&!capture)refresh()})
status();refresh()
