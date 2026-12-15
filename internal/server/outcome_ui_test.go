package server

import "testing"

func TestOutcomeDashboardDisclosure(t *testing.T) {
	runJSHarness(t, "outcome", []string{"assets/js/05_swarm_outcome.js"}, false, `
 const els = {};
 const qs = id => els[id] ||= {
    classList:{toggle(k,b){this[k]=b;}}, dataset:{}, hidden:true,
    setAttribute(k,v){this[k]=v}, contains(){return false}, focus(){},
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
  assert(render() && qs('sw-workspace-split').classList.hidden,'graph starts folded');
  const body = qs('sw-outcome-body'), raw = body.innerHTML;
  assert(raw.includes('Accepted &lt;locally&gt;') && raw.includes('unknown') && raw.includes('exit 0'),'scope and escaping');
  assert(calls.length===0,'no implicit data reads');
  const target = {isConnected:true,dataset:{work:'patch'},closest(){return this}};
  await body.onclick({target});
  assert(calls[0].includes('/outcome/patch?') && calls[0].includes('report_ref=signed') && qs('patch').textContent==='+ <script>','trusted patch read as text');
  const toggle=qs('sw-outcome-toggle');
  toggle.onclick();
  assert(!render() && toggle['aria-expanded']==='true','user expansion survives refresh');
  toggle.onclick();
  assert(render() && toggle['aria-expanded']==='false','user collapse');
  data.swarm.outcome={...data.outcome,view_token:'rev2',summary:'Changed',actions:[]};
  assert(render() && body.innerHTML.includes('Changed') && !body.innerHTML.includes('data-work="patch"'),'fresh evidence required');
  assert(!N.outcome.render(data.swarm,{pendingDeepLinkTask:'t'},'swarm'),'task links retain details');
  assert(!N.outcome.render(data.swarm,{},'workspace'),'workspace mode remains available');
  assert(!N.outcome.render({swarm_id:'legacy'},{},'swarm'),'legacy view fallback');
 })());
 `)
}
