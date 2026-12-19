// Run Memoria's FARI writer and reader directly. No evaluation paths are accepted.
'use strict'
const fs=require('node:fs'), path=require('node:path'), assert=require('node:assert/strict')
const work=process.argv[2], root=path.join(work,'rooms')
const M=require(path.resolve(process.env.MEMORIA,'memory.cjs'))
const names=['chess','checkers','fleet','four']
const sources={}, raw={}
for (let domain=0;domain<4;domain++) {
  const lines=fs.readFileSync(path.join(work,'train'+domain),'utf8').trim().split('\n')
  assert.equal(lines.length,domain<2?40000:10000)
  for (let i=0;i<lines.length;i++) {
    const [id,outcome,plies,cap,seen]=lines[i].split(' ')
    assert.equal(+id,1000000*(1+domain)+i)
    assert.match(seen,/^[012]{18}$/)
    assert.ok(+plies>0 && [-1,0,1].includes(+outcome) && (!+cap || !+outcome))
    const key=names[domain]+(i>=10000?'_extra':'')
    const events=(raw[key]??=[[],[]])
    const s=(sources[key]??={games:0,no_choice:0,wins_first:0,draws:0,loss_first:0,capped:0,plies:0})
    s.games++
    s.plies+=+plies
    s[+cap?'capped':+outcome===1?'wins_first':+outcome===-1?'loss_first':'draws']++
    if (!/[12]/.test(seen)) s.no_choice++
    for (let j=0;j<18;j++) if (seen[j]!=='0')
      events[+seen[j]-1].push(3*(j%9)+1+(j<9?1:-1)*(+outcome))
  }
}
// Keep indivisible groups of 12 within their source, with identical exclusions for every ablation.
for (const [id,sets] of Object.entries(raw)) {
  sources[id].observations=sets.map(e=>e.length)
  sources[id].tail=sets.map(e=>e.length%12)
}
const banks={}
function build(name,ids) {
  const actions=[0,1].map(action=>{
    const room=name+(action?'_plan':'_now')
    const packets=[], counts=Array(27).fill(0)
    for(const id of ids) {
      const ev=raw[id][action]
      for(let i=0;i+12<=ev.length;i+=12) {
        const w=M.writer(room,id+'_'+i/12)
        for(let j=i;j<i+12;j++) {
          let n=ev[j]
          counts[n]++
          w.observe(Math.floor(n/9),Math.floor(n/3)%3,n%3)
        }
        packets.push(w.finish())
      }
    }
    const version=M.publish(root,room,packets), reader=M.reader(root,room,version)
    const expected=Array.from({length:9},(_,ctx)=>{
      const q=reader.query(Math.floor(ctx/3),ctx%3)
      assert.deepEqual(q.counts,counts.slice(3*ctx,3*ctx+3))
      return q.probs[2]+q.probs[1]/2
    })
    return {room,version,events:12*reader.writers,counts,expected}
  })
  const probabilities=actions[1].expected.map((v,k)=>1/(1+Math.exp((actions[0].expected[k]-v)/.05)))
  banks[name]={ids,actions,probabilities}
}
build('shared',names)
for(let i=0;i<2;i++) {
  const n=names[i]
  build(n,[n])
  build(n+'_foreign',names.filter(x=>x!==n))
  build(n+'_more',[n,n+'_extra'])
  const rows=[Array(9).fill(.5),...[n,n+'_foreign','shared',n+'_more'].map(k=>banks[k].probabilities)]
  fs.writeFileSync(path.join(work,'policies'+i),rows.map(row=>row.join(' ')).join('\n')+'\n')
}
fs.writeFileSync(path.join(work,'banks.json'),JSON.stringify({schema:M.schema,sources,banks},null,2)+'\n')
console.log('Shared observations',banks.shared.actions.map(a=>a.events))
