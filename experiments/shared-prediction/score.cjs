'use strict'
const fs=require('node:fs')
const assert=require('node:assert/strict')
const {sha}=require('./memory.cjs')
const features=require('./build/features.json')
const answers=require('./build/answers.json')
const queries=require('./build/queries.json')
const prompts=new Map(require('./build/prompts.json'))
const rows=fs.readFileSync('build/logits.jsonl','utf8').trim().split('\n').map(l=>JSON.parse(l))
const outputs=new Map()
const round=x=>+x.toFixed(5)
const argmax=p=>p.indexOf(Math.max(...p))
for (const [hash,n,z] of rows) {
  assert.equal(sha(prompts.get(hash)),hash)
  assert.ok(!outputs.has(hash) && n>0 && z.length===3 && z.every(Number.isFinite))
  const w=z.map(a=>Math.exp(a-Math.max(...z)))
  const sum=w.reduce((a,b)=>a+b)
  outputs.set(hash,w.map(x=>x/sum))
}
assert.equal(outputs.size,prompts.size)
assert.equal(answers.length,256)
assert.equal(features.length,answers.length)
const reports={}
const base=(r)=>outputs.get(r.plain)
const full=(r)=>outputs.get(r.informed)
const models={qwen:base,qwenShared:full,swapped:(r,i)=>full(features[i^1]),uniform:()=>[1/3,1/3,1/3]}
if(features[0].advice) {
  for (const k of ['advice','rates']) {
    models[k]=r=>outputs.get(r[k])
    models[k+'Swapped']=(r,i)=>outputs.get(features[i^1][k])
  }
}
for(const n of [1,4,16,64,128]) models['fari'+n]=r=>r.history[n]
const proof=[]
for (const split of ['natural','shift','noise']){
  const summary={}
  for(const [name,model] of Object.entries(models)){
    let correct=0,loss=0,ties=0
    features.forEach((r,i)=>{
      const p=model(r,i)
      assert.ok(p.every(x=>x>0) && Math.abs(p.reduce((a,b)=>a+b)-1)<1e-7)
      const y=answers[i][split]
      if (name==='qwenShared' && split==='natural') {
        assert.equal(r.plain,features[i^1].plain)
        assert.notEqual(queries[i].room,queries[i^1].room)
        proof.push({pair:Math.floor((+queries[i].room.slice(-2))/2),base:+(argmax(base(r))===y),shared:+(argmax(p)===y)})
      }
      if(p.filter(x=>x===p[argmax(p)]).length>1) ties++
      correct+=Number(argmax(p)===y)
      loss-=Math.log(p[y])
    })
    summary[name]={correct,ties,accuracy:round(correct/features.length),logLoss:round(loss/features.length)}
  }
  reports[split]=summary
}
const counts=Array(16).fill(0)
for(const {pair,base,shared} of proof) counts[pair]+=shared-base
// Exact total probability by convolution of independently signed cluster sums.
let dist=new Map([[0,1]])
for(const v of counts) {
  const next=new Map()
  for(const [sum,n] of dist) for(const d of [v,-v]) next.set(sum+d,(next.get(sum+d)||0)+n)
  dist=next
}
const change=counts.reduce((x,y)=>x+y)
const p=[...dist].reduce((x,[s,n])=>x+(Math.abs(s)>=Math.abs(change)?n:0),0)/(2**16)
const report={n:features.length,prompts:rows.length,manifest:sha(JSON.stringify(require('./build/manifest.json'))),
  logits:sha(fs.readFileSync('build/logits.jsonl')),change,p,byPair:counts,...reports}
fs.writeFileSync('build/pairs.json',JSON.stringify(proof)+'\n')
fs.writeFileSync('build/score.json',JSON.stringify(report,null,2)+'\n')
console.table(Object.keys(models).map(m=>({model:m,correct:reports.natural[m].correct,loss:reports.natural[m].logLoss,changed:reports.shift[m].correct,noise:reports.noise[m].correct})))
console.log('Qwen difference',change,p)
