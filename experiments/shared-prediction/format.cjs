'use strict'
// Shared by the CLI and measured Qwen treatment. Unobserved contexts abstain.
module.exports=function asPrompt(history,counts){
  if(!/^[ABC]{2,6}$/.test(history) || counts.length!==3 ||
     !counts.every(v=>Number.isSafeInteger(v)&&v>=0)) throw Error('invalid forecast')
  const sum=counts.reduce((a,b)=>a+b,0)
  if(!sum) return null
  const rates=counts.map(v=>Math.round(100*v/sum))
  const prefix=(history.length===6?'Last six: ':'Recent symbols: ')+[...history].join(' ')
  return prefix+'. For this context historical frequencies were A '+rates[0]+'%, B '+rates[1]+'%, C '+rates[2]+'%. Which symbol has the highest probability of occurring next? Answer with one letter only: A, B or C.'
}
