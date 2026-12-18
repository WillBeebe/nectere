// Follow-up on the same held-out panel, extending each existing population.
'use strict'
const fs=require('node:fs')
const assert=require('node:assert/strict')
const {writer,publish,reader,sha}=require('./memory.cjs')
const prompt=require('./format.cjs')
const {root,versions}=require('./build/pool.json')
const examples=require('./build/queries.json')
const held=new Set(examples.map(q=>parseInt(q.prefix,3)))
const rng=seed=>n=>Math.floor(((seed=seed*16807%2147483647)/2147483647)*n)
const rule=rng(829121)
const modes=Array.from({length:32},()=>Array.from({length:9},()=>rule(3)))
const train=rng(3178823)
const dest=fs.mkdtempSync('build/extended-')
const out='build/scale/build'
fs.mkdirSync(out,{recursive:true})
const tree={}
for(const [room,stages] of Object.entries(versions)){
  assert(room.startsWith('second'))
  const id=Number(room.slice(-2))
  fs.cpSync(root+'/'+room,dest+'/'+room,{recursive:true})
  let last=stages[128], offset=128
  tree[room]={128:last}
  for (const n of [512,2048,4096]){
    const packets=[]
    for(let j=offset;j<n;j++){
      const w=writer(room,room+'_'+j)
      for(let i=0;i<12;i++){
        let h=train(729)
        while(held.has(h))h=train(729)
        const k=h%9, mode=modes[id][k]
        const next=train(4) ? mode : (mode+1+train(2))%3
        w.observe(Math.floor(k/3),k%3,next)
      }
      packets.push(w.finish())
    }
    last=publish(dest,room,packets,last)
    tree[room][n]=last
    offset=n
  }
}
const jobs=new Map()
const data=examples.map(({room,prefix})=>{
  const bySize={}
  for(const [size,v] of Object.entries(tree[room])){
    const r=reader(dest,room,v)
    assert.equal(r.writers,Number(size))
    const answer=r.query(+prefix[4],+prefix[5])
    bySize[size]=answer
  }
  const q=prompt([...prefix].map(k=>'ABC'[k]).join(''),bySize[4096].counts)
  const key=sha(q)
  jobs.set(key,q)
  return {key,bySize}
})
for(const [name,value] of Object.entries({tree,data,prompts:[...jobs]}))
  fs.writeFileSync(out+'/'+name+'.json',JSON.stringify(value)+'\n')
fs.writeFileSync('build/extended-root',dest+'\n')
console.log(4096*32,'writers,',jobs.size,'distinct forecasts')
