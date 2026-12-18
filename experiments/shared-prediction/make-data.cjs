'use strict'
const fs=require('node:fs')
const {writer,publish,schema,sha}=require('./memory.cjs')
const rng=seed=>n=>Math.floor(((seed=seed*16807%2147483647)/2147483647)*n)
const confirm=process.argv[2]==='confirm'
const unit=i=>(confirm?'second':'room')+String(i).padStart(2,'0')
const prefix=n=>n.toString(3).padStart(6,'0')
const pick=r=>r(729)
const split=rng(confirm?639081:11903), hold=new Set()
while(hold.size<128) hold.add(pick(split))
const rule=rng(confirm?829121:563993)
const modes=Array.from({length:32},()=>Array.from({length:9},()=>rule(3)))
function outcome(r,k) { return r(4) ? k : (k+1+r(2))%3 }
const root=fs.mkdtempSync('build/pool-')
const versions={}, train=rng(confirm?879253:8731)
for (let id=0;id<32;id++) {
  const room=unit(id)
  const packets=[]
  for(let j=0;j<128;j++){
    const agent=writer(room,room+'_'+j)
    for(let i=0;i<12;i++){
      let h=pick(train)
      while(hold.has(h)) h=pick(train)
      const k=h%9
      agent.observe(Math.floor(k/3),k%3,outcome(train,modes[id][k]))
    }
    packets.push(agent.finish())
  }
  let last=null,start=0
  versions[room]={}
  for(const n of [1,4,16,64,128]){
    last=publish(root,room,packets.slice(start,n),last)
    versions[room][n]=last
    start=n
  }
}
// Outcomes are withheld from the executable that runs the language model.
const test=rng(confirm?318011:774117), noise=rng(confirm?901213:188921)
const queries=[],answers=[]
let pair=0
for(const h of hold) {
  for(let side=0;side<2;side++){
    const id=2*(pair%16)+side
    const mode=modes[id][h%9]
    queries.push({room:unit(id),prefix:prefix(h)})
    answers.push({natural:outcome(test,mode),shift:outcome(test,(mode+1)%3),noise:noise(3)})
  }
  pair++
}
for(const [name,object] of Object.entries({queries,answers,pool:{root,versions}})) fs.writeFileSync('build/'+name+'.json',JSON.stringify(object)+'\n')
const manifest={schema,writers:4096,observations:4096*12,versions,queries:sha(JSON.stringify(queries)),answers:sha(JSON.stringify(answers))}
fs.writeFileSync('build/manifest.json',JSON.stringify(manifest,null,2)+'\n')
console.log(root, sha(JSON.stringify(manifest)))
