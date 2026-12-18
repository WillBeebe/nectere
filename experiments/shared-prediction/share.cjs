#!/usr/bin/env node
'use strict'
// Local trusted clients. Only send aggregates to a shared directory.
const fs=require('node:fs')
const {reader,writer,publish} = require('./memory.cjs')

function context(text) {
  if (typeof text!=='string' || !/^[ABC]{2,6}$/.test(text)) throw Error('expected 2 to 6 symbols from ABC')
  return [...text.slice(-2)].map(c=>'ABC'.indexOf(c))
}
function run([op,root,group,...args]) {
  if(!root || !group) throw Error('supply a directory and group')
  if(op==='learn' && !args.length) {
    const {id,events}=JSON.parse(fs.readFileSync(0,'utf8'))
    if(!Array.isArray(events) || events.length!==12) throw Error('expected 12 labeled outcomes')
    const w=writer(group,id)
    for(const [history,label] of events){
      if(typeof label!=='string'||!/^[ABC]$/.test(label)) throw Error('invalid outcome')
      w.observe(...context(history),'ABC'.indexOf(label))
    }
    return w.finish()
  }
  if(op==='publish' && args.length===1) {
    const packets=fs.readFileSync(0,'utf8').trim().split('\n').map(s=>JSON.parse(s))
    const version=publish(root,group,packets,args[0]==='initial'?null:args[0])
    return {group,version,writers:reader(root,group,version).writers}
  }
  if(op==='predict' && (args.length===1 || args.length===2)){
    const bank=reader(root,group,args[1])
    const answer=bank.query(...context(args[0]))
    const label='ABC'[answer.pick]
    const evidence=answer.counts.reduce((a,b)=>a+b)
    const unique=answer.counts.filter(n=>n===Math.max(...answer.counts)).length===1
    return {group,version:bank.version,writers:bank.writers,evidence,counts:answer.counts,probabilities:answer.probs,
      prediction:unique?label:null, prompt:require('./format.cjs')(args[0],answer.counts),
      advice:unique?'The learned Fari forecast for this pattern is '+label+'.':'No unique historical favorite.'}
  }
  throw Error('use learn DIR GROUP, publish DIR GROUP initial|SHA256 or predict DIR GROUP HISTORY [SHA256]')
}
try { console.log(JSON.stringify(run(process.argv.slice(2)))) }
catch(e){ console.error(e.message); process.exitCode=1 }
