package server

import "testing"

func TestEvidenceWidget(t *testing.T) {
	runJSHarness(t, "evidence-widget", []string{"assets/js/07_evidence.js"}, false, `
let download, revoked;
function element(tag) {
  return {
    tag, children:[], setAttribute(k,v){this[k]=v}, append(...a){this.children.push(...a)},
    replaceChildren(...a){this.children=a}, click(){this.onclick?.()},
  };
}
globalThis.document={createElement:element};
globalThis.Blob=class {constructor(parts){this.data=parts.join('');this.size=this.data.length}};
globalThis.URL={createObjectURL(blob){download=blob.data;return 'blob:test'}, revokeObjectURL(url){revoked=url}};
globalThis.setTimeout=fn=>fn();
`, `
runPromise((async()=>{
  const box=element('div');
  const render=view=>window.__nectere.evidence.render(box,view);
  const hex=x=>x.repeat(64);
  const points=['a','b','c'].map((letter,i)=>({
    hash:hex(letter),sequence:i+1,at:1700000000000+i,build:'1.16.0',config:hex('f'),
    changed:['node'+i], updates:[{status:'running'}], state:'private'
  }));
  const run=(checkpoints,extra={})=>({type:'pipeline',id:'p',verified:true,
    root:checkpoints[checkpoints.length-1].hash,checkpoints,...extra});
  const row=()=>box.children[0].children;
  render(run(points,{partial:true}));
  const [summary,range,meta,actions,result]=row();
  assert(summary.textContent.includes('Partial') && !range.hidden,'partial source and checkpoint inspector');
  assert(meta.textContent.includes('node2 running'),'show latest state');
  range.value=0;
  range.oninput();
  assert(meta.textContent.includes('node0 running'),'earlier state');
  const [save,open,file]=actions.children;
  save.click();
  const saved=JSON.parse(download);
  assert(revoked==='blob:test' && saved.checkpoints.length===3 && saved.root===hex('c'),'save and clean up');
  assert(!/private|node0|running/.test(download),'export excludes node names, updates and raw state');
  async function compare(data,size=1) {
    file.files=[{size,text:async()=>JSON.stringify(data)}];
    await file.onchange();
    return result.textContent;
  }
  assert((await compare(saved)).includes('All 3'),'exact');
  assert((await compare({...saved,id:'elsewhere'})).includes('this run'),'other chain');
  assert((await compare(saved,2**26)).includes('16 MiB'),'bound reads');
  const changed=JSON.parse(download);
  changed.checkpoints[1].hash=hex('d');
  assert((await compare(changed)).includes('difference at #2'),'first link mismatch');
  changed.checkpoints[1]={...saved.checkpoints[1],config:hex('e')};
  assert((await compare(changed)).includes('configuration'),'reject altered metadata');
  render(run(points.slice(0,2)));
  assert((await compare(saved)).includes('ends before saved checkpoint #3'),'missing suffix');
  render(run([...points,{...points[2],sequence:4,hash:hex('d')}]));
  assert((await compare(saved)).includes('Matches through #3'),'extension');
  render(run([...points.slice(0,2),{...points[2],sequence:4,folded:hex('d')}],{partial:true}));
  assert((await compare(saved)).includes('no longer retained'),'folded tail');
  render(run(points,{verified:false,invalid_at:2}));
  assert(box.children[0].textContent.includes('failed at #2') && !row().length,'failed chain has no controls');
  render(run(points,{root:hex('0')}));
  assert(box.children[0].textContent.includes('failed'),'reject mismatched tip');
  render({type:'recording',id:'s',root:hex('a'),verified:true,checkpoints:[
    {...points[0],policy:hex('e'),config:'private file',tokens:[65535],payload:'private message'}
  ]});
  assert(row()[1].hidden,'recording state is shown separately');
  row()[3].children[0].click();
  assert(!/private|65535/.test(download) && JSON.parse(download).checkpoints[0].config===hex('e'),
    'recording exports only the policy digest');
  render(null);
  assert(!box.children.length,'clear on close');
})());
`)
}
