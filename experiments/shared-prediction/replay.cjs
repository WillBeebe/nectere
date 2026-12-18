'use strict'
const fs=require('node:fs')
const {execFileSync}=require('node:child_process')
const {reader}=require('./memory.cjs')
const faric=process.env.FARIC || '../../../fari/games/tell/build/faric'
const read=p=>fs.readFileSync(p,'utf8')
const write=(file,s)=>fs.writeFileSync('build/'+file,s)
const queries=require('./build/queries.json')
const answers=require('./build/answers.json')
const features=require('./build/features.json')
const {root,versions}=require('./build/pool.json')
const logits=new Map(read('build/logits.jsonl').trim().split('\n').map(s=>{
  const [key,,z]=JSON.parse(s)
  return [key,z.indexOf(Math.max(...z))]
}))
const large=require('./build/scale/build/data.json')
const bigOutput=new Map(read('build/scale/build/logits.jsonl').trim().split('\n').map(s=>{
  const [key,,z]=JSON.parse(s)
  return [key,z.indexOf(Math.max(...z))]
}))
const sizes=[1,4,16,64,128,512,2048,4096]
const code=['fn start()',...sizes.map((n,i)=>'    set sizes('+i+') = '+n)]
queries.forEach(({room,prefix},i)=>{
  const f=features[i]
  const preds=[f.plain,f.informed,f.rates,f.advice,features[i^1].rates].map(key=>logits.get(key))
  preds.push(bigOutput.get(large[i].key))
  if(!preds.every(Number.isInteger)) throw Error('missing inference')
  const args=[i,parseInt(prefix,3),Number(room.slice(-2)),answers[i].natural,...preds]
  code.push('    call record('+args.join(', ')+')')
  sizes.forEach((n,j)=>{
    const counts=n>128 ? large[i].bySize[n].counts : reader(root,room,versions[room][n]).query(+prefix[4],+prefix[5]).counts
    code.push('    call sample('+[i,j,...counts].join(', ')+')')
  })
})
code.push('end')
write('replay.fari',[read('replay.fari'),code.join('\n'),read('view.fari')].join('\n'))
const compile=(type,src)=>execFileSync(faric,[type,src],{encoding:'utf8'})
const game=compile('game','build/replay.fari')
const css=compile('css','theme.fari')
write('replay.cjs',game)
write('Memory.html','<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Fari · First impressions</title><style>'+css+'</style><body><script>'+game+'</script></body></html>\n')
const g=require('./build/replay.cjs')()
const assert=require('node:assert/strict')
for(let i=0;i<256;i++){
  assert.equal([...Array(6).keys()].map(k=>g.symbol(k)).join(''),queries[i].prefix)
  for(let j=0;j<sizes.length;j++){
    g.level(j)
    const ps=features[i].history[sizes[j]] || large[i].bySize[sizes[j]].probs
    assert.equal(g.forecast(),ps.indexOf(Math.max(...ps)))
  }
  assert.equal(g.field(2),answers[i].natural)
  assert.equal(g.field(6),logits.get(features[i].advice))
  assert.equal(g.field(7),logits.get(features[i^1].rates))
  assert.equal(g.field(8),bigOutput.get(large[i].key))
  g.shift(1)
}
console.log('Verified 256 replay rows at eight scales.')
