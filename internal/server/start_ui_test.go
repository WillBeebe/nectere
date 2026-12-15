package server

import "testing"

func TestGuidedDashboardStart(t *testing.T) {
	runJSHarness(t, "guided-start", []string{"assets/js/05_swarm_outcome.js"}, false, `
 const els = {};
 const qs = id => els[id] ||= {
    tagName:'TEXTAREA', value:'', placeholder:'Repair a failing test',
    classList:{toggle(k,b){this[k]=b;}}, focus(){this.focused=true;},
    querySelector(q){return qs(id+'/'+q)}
 };
 let hosted = false, reads = 0, calls = [];
 const C = {async handoff(prompt,conv){calls.push({prompt,conv,hosted});return hosted}};
 const N = window.__nectere={fmt:{qs,esc:String},_swarmInternals:C,api:{
   isSidecarHosted:()=>hosted, currentConvId:()=>'here',
   async fetch(url){
     assert(url==='/api/agents/inventory','only inventory is read');
     if (++reads === 1) throw Error('offline');
     return {profiles:[{id:'available',available:true,trusted:true},{id:'unknown',available:true,trusted:false}]};
   }
 }};
 `, `
 runPromise((async()=>{
   N.outcome.bindStart();
   const goal = qs('start-goal'), btn = qs('btn-empty-start-swarm'), chooser = qs('start-profiles');
   await btn.onclick();
   assert(!reads && !calls.length && btn.disabled,'no empty requests or background inventory');
   qs('start-example').onclick();
   const base = qs('start-text').textContent;
   assert(!btn.disabled && btn.textContent==='Copy request' && base.startsWith('/nectere Repair') &&
     base.includes('guided_review=true') && base.includes('independent parked verifier'),'explicit guided preview');
   await btn.onclick();
   assert(calls.length===1 && calls[0].prompt===base && !calls[0].hosted && qs('start-preview').open,'manual fallback');
   chooser.open = true;
   await chooser.ontoggle();
   assert(qs('start-inventory').textContent.includes('unavailable') && !btn.disabled,'catalog failure permits role defaults');
   await chooser.ontoggle();
   const choose = profile=>qs('start-inventory/[data-profiles]').onclick({target:{closest:()=>({dataset:{profile}})}});
   choose('unknown');
   assert(qs('start-text').textContent===base,'untrusted selection ignored');
   choose('available');
   assert(!chooser.open && qs('start-text').textContent.includes('"available"'),'optional request previewed');
   qs('start-selection/button').onclick();
   assert(qs('start-text').textContent===base,'selection removed');
   hosted = true;
   await btn.onclick();
   assert(calls.length===1 && btn.textContent==='Send to chat','host switch requires acknowledgement');
   await Promise.all([btn.onclick(),btn.onclick()]);
   await btn.onclick();
   assert(btn.disabled && calls.length===2 && calls[1].conv==='here' && calls[1].hosted,'only one send');
   goal.value='Another goal';
   goal.oninput();
   assert(!btn.disabled && reads===2,'changed goal ready');
   let started = 0;
   N.state = {health:{ls_connected:true},workspaceUris:['file:///project']};
   N.api.postJson = async (path,body) => {
     assert(path === '/_sidecar/new-conversation' && body.workspaceUris[0] === 'file:///project','new plan targets this workspace');
     assert(body.message === qs('start-text').textContent, 'sent preview unchanged');
     started++;
     return {ok:true, conversationId:'new'};
   };
   hosted=false;
   await btn.onclick();
   assert(btn.textContent==='Start plan' && started===0, 'capability change requires a fresh click');
   await Promise.all([btn.onclick(),btn.onclick()]);
   assert(started===1 && btn.disabled, 'connected browser starts one conversation');
 })());
 `)
}
