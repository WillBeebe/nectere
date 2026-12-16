package server

import "testing"

func TestPlanChatTargetsAndDraftIsolation(t *testing.T) {
	runJSHarness(t, "plan_chat", []string{"assets/js/05_plan_chat.js"}, false, `
const elements = {}, calls = [], copied = [];
const qs = id => elements[id] ||= {
  tagName:'DIV', dataset:{}, value:'', classList:{contains:()=>false, toggle(){}},
  focus(){this.focused=true}, setSelectionRange(){},
  setAttribute(k,v){this[k]=v}, scrollHeight:10, scrollTop:0, clientHeight:10
};
const el = qs('chat-draft');
const write = text => {el.value=text;el.oninput()};
const send = () => qs('chat-form').onsubmit({preventDefault(){}});
const a = {swarm_id:'a',coordinator_conversation_id:'explicit',tasks:{test:{name:'test',purpose:'Test exports'}}};
const b = {swarm_id:'b',coordinator_conversation_id:'second',tasks:{}};
let view, fail=false, finish;
const paint = sw => {
  view = {activeSwarm:sw,boardSwarmId:'a',boardEntries:[
    {kind:'chat',task_name:'test',author:'worker',text:'<img> ready'},
    {kind:'commitment',text:'internal commitment'}]};
  N.planChat.render(view);
};
globalThis.document = {hidden:true,addEventListener(){}};
globalThis.matchMedia=()=>({matches:true});
globalThis.requestAnimationFrame=fn=>fn();
Object.defineProperty(globalThis,'navigator',{configurable:true,value:{clipboard:{writeText:async m=>copied.push(m)}}});
const N=window.__nectere={
  fmt:{qs,redactPaths:s=>s,esc:s=>String(s).replaceAll('<','&lt;')},
  _swarmInternals:{view:()=>view,closeSwarmInspector(){}},
  state:{health:{ls_connected:true}},
  api:{currentConvId:()=>'unrelated',
    async postJson(path,body){
      calls.push([path,body]);
      if(fail)throw Error('uncertain');
      return new Promise(r=>{finish=()=>r({ok:true,conversationId:body.conversationId})});
    }}
};
`, `
runPromise((async()=>{
  paint(a);
  const log=qs('chat-log');
  assert(log.innerHTML.includes('&lt;img> ready') && log.innerHTML.includes('data-chat-task="test"') &&
    !log.innerHTML.includes('internal commitment'),'team chat is linked, escaped and limited to messages');
  write('draft');
  N.planChat.ask(a,a.tasks.test);
  assert(!calls.length && el.focused && el.value.startsWith('draft') && el.value.includes('“test” (attempt 1)'),'task link is editable and never auto-sent');
  write('first');
  paint(b);
  assert(el.value==='' && !log.innerHTML.includes('ready'),'second plan shows no first-plan content');
  write('second draft');
  paint(a);
  assert(el.value==='first','restored draft');
  const sending=send();
  await send();
  assert(calls.length===1 && calls[0][0]==='/_sidecar/send-message' && calls[0][1].conversationId==='explicit','once to selected coordinator');
  paint(b);
  finish(); await sending;
  assert(el.value==='second draft' && !log.innerHTML.includes('first'),'stale delivery cannot erase or echo into another plan');
  fail=true;
  await send(); await send();
  assert(el.value==='second draft' && calls.length===2 && qs('chat-send').disabled,'uncertain send retained and not automatically retried');
  paint({...b,coordinator_conversation_id:''});
  assert(!el.value && qs('chat-send').textContent==='Copy','no fallback to unrelated host chat');
  write('for offline chat');
  await send();
  assert(copied[0]==='for offline chat' && calls.length===2,'explicit clipboard action');
  paint(a); write('connected');
  N.state.health.ls_connected=false;
  await send();
  assert(calls.length===2 && copied.length===1,'changed action requires confirmation');
  N.state.health.ls_connected=true;
  await send();
  assert(calls.length===2 && copied.length===1,'copy cannot become send on reconnect');
  fail=false;
  const next=send(); write('new draft'); finish(); await next;
  assert(el.value==='new draft' && log.innerHTML.includes('connected'),'preserve newer edits and show acknowledged messages');
})());
`)
}
