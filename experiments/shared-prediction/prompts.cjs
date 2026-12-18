'use strict'
const fs=require('node:fs')
const {reader,sha}=require('./memory.cjs')
const {root,versions}=require('./build/pool.json')
const queries = require('./build/queries.json')
const jobs = new Map()
function job(prefix,counts,style){
  const symbols=prefix.split('').map(c=>'ABC'[+c]).join(' ')
  const info=counts?' Previous outcomes following the same last two symbols: A='+counts[0]+', B='+counts[1]+', C='+counts[2]+'.':''
  let question='Predict the next symbol. Last six: '+symbols+'.'+info+' Answer A, B or C only.'
  if(style==='rates'){
    question=require('./format.cjs')(symbols.replaceAll(' ',''),counts)
  }
  if(style==='advice'){
    question='Last six: '+symbols+'. The learned Fari forecast for this pattern is '+counts+'. Predict the most likely next symbol using that evidence. Answer A, B or C only.'
  }
  const id=sha(question)
  jobs.set(id,question)
  return id
}
const features=queries.map(({room,prefix})=>{
  const history={}
  for(const n of [1,4,16,64,128]){
    const g=reader(root,room,versions[room][n])
    const hint=g.query(+prefix[4],+prefix[5])
    history[n]=hint.probs
    if(n===128){
      const row={history,plain:job(prefix),informed:job(prefix,hint.counts)}
      if(room.startsWith('second')){
        row.advice=job(prefix,'ABC'[hint.pick],'advice')
        row.rates=job(prefix,hint.counts,'rates')
      }
      return row
    }
  }
})
fs.writeFileSync('build/features.json',JSON.stringify(features)+'\n')
fs.writeFileSync('build/prompts.json',JSON.stringify([...jobs])+'\n')
console.log(jobs.size,'distinct prompts')
