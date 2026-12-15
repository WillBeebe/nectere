package server

import "testing"

func TestOutcomeDashboardDisclosure(t *testing.T) {
	runJSHarness(t, "outcome", []string{"assets/js/05_swarm_outcome.js"}, false, `
 const els = {};
 const qs = id => els[id] ||= {
    showModal(){this.open=true}, close(){this.open=false},
    classList:{toggle(k,b){this[k]=b;}}, dataset:{}, hidden:true,
    setAttribute(k,v){this[k]=v}, getAttribute(k){return this[k]}, contains(){return false}, focus(){},
    querySelector(q){return q==='[data-patch]' ? qs('patch') : null}
 };
 const esc = x => String(x).replaceAll('<','&lt;').replaceAll('>','&gt;');
 const calls = [];
 const document = globalThis.document = {activeElement:null};
 const C = {hasStore:()=>false,S:{},renderSwarmOverview:()=>render()};
 const N = window.__nectere={fmt:{qs,esc},_swarmInternals:C,api:{async fetch(url){
   calls.push(url);
   return {task:"t", generation:2, report_ref:"signed",ref:"p",offset:0,next_offset:null,content:"+ <script>"};
 }}};
 `, `
 const data = {swarm:{swarm_id:'s'}, outcome:{
   version:1,view_token:"rev",summary:'Accepted <locally>',work:'completed',verification:'reported',acceptance:'accepted',
   deliveries:[{target:'package',state:'unknown'}], actions:['inspect_changes'],subject:{task:"t",generation:2,report_ref:"signed"},
   evidence:[{kind:'task_handoff',state:'verified'},{kind:'patch',ref:'p'},{kind:'execution',state:'recorded',scope:'recorded input',exit_code:0}]}};
 N.outcome.attach(data);
 function render(){return N.outcome.render(data.swarm,{},'swarm')}
 runPromise((async()=>{
  render();
  const dialog = qs('sw-outcome');
  assert(!dialog.open && !qs('sw-workspace-split').classList.hidden, 'graph starts visible');
  const body = qs('sw-outcome-body'), raw = body.innerHTML;
  assert(raw.includes('Accepted &lt;locally&gt;') && raw.includes('unknown') && raw.includes('exit 0'),'scope and escaping');
  assert(calls.length===0,'no implicit data reads');
  const toggle=qs('sw-outcome-toggle');
  toggle.onclick();
  assert(dialog.open && !qs('sw-workspace-split').classList.hidden, 'progress opens over graph');
  const target = {isConnected:true,dataset:{work:'patch'},closest(){return this}};
  await body.onclick({target});
  assert(calls[0].includes('/outcome/patch?') && calls[0].includes('report_ref=signed') && qs('patch').textContent==='+ <script>','trusted patch read as text');
  render();
  assert(dialog.open, 'refresh keeps the open dialog');
  dialog.close();
  data.swarm.outcome={...data.outcome,view_token:'rev2',summary:'Changed',actions:[]};
  render();
  assert(!dialog.open && body.innerHTML.includes('Changed') && !body.innerHTML.includes('data-work="patch"'),'fresh evidence required');
  N.outcome.render(data.swarm,{pendingDeepLinkTask:'t'},'swarm');
  assert(toggle.classList.hidden && !dialog.open,'task links retain details');
  N.outcome.render(data.swarm,{},'workspace');
  assert(toggle.classList.hidden,'workspace mode remains available');
  N.outcome.render({swarm_id:'legacy'},{},'swarm');
  assert(toggle.classList.hidden,'legacy view fallback');
 })());
 `)
}
