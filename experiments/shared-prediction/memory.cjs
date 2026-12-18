// Filesystem transport. All learning, aggregation and inference run in Fari.
'use strict'
const fs = require('node:fs')
const path = require('node:path')
const {createHash,randomUUID}=require('node:crypto')
const machine = require('./build/collective.cjs')
const sha = b => createHash('sha256').update(b).digest('hex')
const schema = 'tell-abc-v1-'+sha(fs.readFileSync(path.join(__dirname,'shared.fari')))
const token = x=>typeof x==='string' && /^[a-z0-9][a-z0-9_-]{0,62}$/.test(x)
function check(ok, reason='invalid contribution'){ if(!ok) throw Error(reason) }
const cells = g=>Array.from({length:27},(_,i)=>g.cell(i))
function writer(group,id) {
  check(token(group)&&token(id))
  const g=machine()
  let n=0
  return {
    observe(a,b,k){check(g.learn(a,b,k)===1); n++},
    finish(){check(n===12,'incomplete batch'); g.freeze(); return {schema,group,id,counts:cells(g)}}
  }
}
function apply(g,counts,writers){
  check(Array.isArray(counts)&&counts.length===27)
  for(let i=0;i<27;i++) check(Number.isSafeInteger(counts[i]) && g.stage(i,counts[i])===1)
  check(g.merge(writers)===1)
}
function write(dir,name,data) {
  const tmp=path.join(dir,'.'+randomUUID())
  fs.writeFileSync(tmp,data,{flag:'wx',mode:0o600})
  fs.renameSync(tmp,path.join(dir,name))
}
function load(root,group,version){
  check(token(group),'bad group')
  const dir = path.join(root,group)
  const v = version===undefined ? fs.readFileSync(path.join(dir,'current'),'utf8') : version
  check(typeof v==='string' && /^[0-9a-f]{64}$/.test(v),'bad version')
  const buf=fs.readFileSync(path.join(dir,v+'.json'))
  check(sha(buf)===v,'corrupt memory')
  const data=JSON.parse(buf)
  check(data.schema===schema && data.group===group,'schema or group mismatch')
  return {v,data}
}
function reader(root,group,version){
  const {v,data}=load(root,group,version)
  const g=machine()
  apply(g,data.counts,data.writers)
  g.freeze()
  return Object.freeze({version:v,writers:g.contributors(),query(a,b){
    check(g.symbol(a)&&g.symbol(b),'bad context')
    const i=g.address(a,b,0)
    return {counts:[0,1,2].map(k=>g.cell(i+k)),probs:[0,1,2].map(k=>g.probability(a,b,k)),pick:g.predict(a,b)}
  }})
}
// One publisher per population. Keep replay IDs outside the inference file.
function publish(root,group,packets,expected=null){
  check(token(group) && packets.length>0)
  const dir=path.join(root,group)
  fs.mkdirSync(dir,{recursive:true})
  const lock=path.join(dir,'.publishing')
  fs.mkdirSync(lock)
  try {
    const g=machine()
    const old=fs.existsSync(path.join(dir,'current'))?load(root,group):null
    check((old?.v??null)===expected,'stale base')
    let ids=new Set()
    if(old){
      apply(g,old.data.counts,old.data.writers)
      const raw=fs.readFileSync(path.join(dir,old.v+'.ids'))
      check(sha(raw)===old.data.registry,'corrupt registry')
      ids=new Set(JSON.parse(raw))
      check(ids.size===g.contributors(),'invalid registry')
    }
    for(const p of packets){
      check(p.schema===schema && p.group===group && token(p.id))
      check(!ids.has(p.id),'duplicate writer')
      apply(g,p.counts,1)
      ids.add(p.id)
    }
    const registry=JSON.stringify([...ids].sort())
    const buf=JSON.stringify({schema,group,previous:expected,writers:g.contributors(),counts:cells(g),registry:sha(registry)})
    const v=sha(buf)
    write(dir,v+'.ids',registry)
    write(dir,v+'.json',buf)
    write(dir,'current',v)
    return v
  } finally { fs.rmdirSync(lock) }
}
module.exports={reader,writer,publish,sha,schema}
