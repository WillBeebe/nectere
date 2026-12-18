(() => {
 const N=window.__nectere,C=N._swarmInternals,bar=document.querySelector('#sw-step-bar');
 const tasks=Array.from({length:96},(_,i)=>({name:'step_'+i,status:'pending',generation:1}));
 const model={effectiveTasks:tasks,taskBuckets:[],bucketOf:t=>t.status,pct:0};
 const raf=window.requestAnimationFrame,caf=window.cancelAnimationFrame;
 let q=null;
 window.requestAnimationFrame=fn=>{if(q)throw Error('Multiple queued updates');q=fn;return 1};
 window.cancelAnimationFrame=()=>{q=null};
 function flush(){if(q){let f=q;q=null;f(0)}}
 function draw(toggle){
   if(toggle) tasks[0].status=tasks[0].status==='failed'?'pending':'failed';
   C.renderSwarmStepBar(null,null,null,model);flush();
 }
 function check(toggle){
   const before=Array.from(bar.querySelectorAll('button'));
   const obs=new MutationObserver(()=>{});
   obs.observe(bar,{attributes:true,childList:true,subtree:true,characterData:true});
   draw(toggle);
   const muts=obs.takeRecords();obs.disconnect();
   const after=Array.from(bar.querySelectorAll('button'));
   if (after.length!==64 || after[0].classList.contains('is-failed')!==(tasks[0].status==='failed')) throw Error('Wrong output');
   return {kept:after.filter((x,i)=>x===before[i]).length,records:muts.length,attrs:muts.filter(r=>r.type==='attributes').length,removed:muts.reduce((n,r)=>n+r.removedNodes.length,0)};
 }
 function time(toggle,n,layout=false){
   const t=performance.now();
   for(let i=0;i<n;i++){draw(toggle);if(layout)void bar.offsetWidth}
   return (performance.now()-t)/n;
 }
 function median(arr){return arr.sort((a,b)=>a-b)[Math.floor(arr.length/2)]}
 try {
   draw(false);
   const changed=check(true),unchanged=check(false);
   time(true,60); time(false,60); time(true,30,true);
   const changedMs=[],unchangedMs=[],layoutMs=[];
   for(let i=0;i<9;i++){changedMs.push(time(true,80));unchangedMs.push(time(false,80));layoutMs.push(time(true,24,true))}
   return {changed,unchanged,changedMs:median(changedMs),unchangedMs:median(unchangedMs),layoutMs:median(layoutMs)};
 } finally {
   window.requestAnimationFrame=raf;window.cancelAnimationFrame=caf;C.renderSwarmStepBar();
 }
})()
