'use strict'
const assert=require('node:assert/strict')
const fs=require('node:fs')
const {sha}=require('./memory.cjs')
const targets=require('./build/answers.json')
const features=require('./build/features.json')
const out='build/scale/build'
const data=require('./build/scale/build/data.json')
const prompts=new Map(require('./build/scale/build/prompts.json'))
const predictions=new Map()
const best=a=>a.indexOf(Math.max(...a))
for (const s of fs.readFileSync(out+'/logits.jsonl','utf8').trim().split('\n')){
  const [id,,z]=JSON.parse(s)
  assert.equal(sha(prompts.get(id)),id)
  assert.ok(!predictions.has(id) && z.length===3 && z.every(Number.isFinite))
  const exp=z.map(x=>Math.exp(x-Math.max(...z)))
  predictions.set(id,exp.map(x=>x/exp.reduce((a,b)=>a+b)))
}
assert.equal(prompts.size,predictions.size)
const results={contributors:131072,perRoom:4096,examples:131072*12,n:targets.length,
  prompts:prompts.size,dataSHA:sha(fs.readFileSync(out+'/data.json'))}
const methods={qwen4096:(_,i)=>predictions.get(data[i].key),swapped4096:(_,i)=>predictions.get(data[i^1].key)}
for(const size of [128,512,2048,4096])methods['fari'+size]=x=>x.bySize[size].probs
for (const [method,fn] of Object.entries(methods)){
  let natural=0,shift=0,noise=0,loss=0,agreement=0
  for (const [i,x] of data.entries()){
    assert.deepEqual(x.bySize[128].probs,features[i].history[128])
    const p=fn(x,i),y=targets[i]
    const pred=best(p)
    natural+=Number(pred===y.natural)
    shift+=Number(pred===y.shift)
    noise+=Number(pred===y.noise)
    loss-=Math.log(p[y.natural])
    agreement+=Number(pred===x.bySize[4096].pick)
  }
  results[method]={natural,shift,noise,loss:+(loss/data.length).toFixed(5),agreement}
}
console.log(results)
fs.writeFileSync(out+'/score.json',JSON.stringify(results,null,2)+'\n')
