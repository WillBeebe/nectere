// Only training logs enter the publisher. Each arm contains the same games.
'use strict'
const fs = require('node:fs')
const path = require('node:path')
const assert = require('node:assert/strict')
const M = require(path.resolve(process.env.MEMORIA, 'memory.cjs'))
const [work, out] = process.argv.slice(2)
const pool = path.join(work, 'pool')
const save = (file, obj) => fs.writeFileSync(path.join(out, file), JSON.stringify(obj,null,2)+'\n')
const pins = {}, forecasts = {}
for (const [index,game] of ['chess','checkers'].entries()) {
  const rows = fs.readFileSync(path.join(work,'train'+index),'utf8').trim().split('\n')
    .map(line=>line.split(' ').map(Number))
  const start = 4100000 + 1000000*index
  let last = start-1
  for (const row of rows) {
    assert(row.length===15 && row.every(Number.isSafeInteger))
    assert(row[0]>last && row[0]<start+20000)
    assert([0,1].includes(row[1]) && row.slice(2,4).every(k=>k>=0 && k<=2))
    assert(row.slice(4,7).every(z=>z>=-1 && z<=1))
    last=row[0]
  }
  const batches = Math.floor(rows.length/12)
  pins[game] = {reached:rows.length, retained:12*batches, rooms:[]}
  for (const [action,name] of ['base','leader','runner'].entries()) {
    const room = 'branch_v1_'+game+'_'+name
    const packets = []
    for (let j=0; j<batches; ++j) {
      const batch=rows.slice(12*j,12*j+12)
      const id='batch_'+M.sha(JSON.stringify(batch.map(r=>r.slice(0,4)))).slice(0,48)
      const writer=M.writer(room,id)
      for (const row of batch) writer.observe(row[2],row[3],row[4+action]+1)
      packets.push(writer.finish())
    }
    // Exercise a second publication. A pinned reader must survive head changes.
    const cut=Math.floor(packets.length/2)
    const first=M.publish(pool,room,packets.slice(0,cut))
    const read=version=>{
      const reader=M.reader(pool,room,version)
      return Array.from({length:9},(_,i)=>{
        const q=reader.query(Math.floor(i/3),i%3)
        return {counts:q.counts,probabilities:q.probs}
      })
    }
    const before=read(first)
    const version=M.publish(pool,room,packets.slice(cut),first)
    assert.deepEqual(before,read(first))
    pins[game].rooms.push({room,first,version})
    const dest=path.join(out,'rooms',room)
    fs.mkdirSync(dest,{recursive:true})
    for (const pin of [first,version]) {
      fs.copyFileSync(path.join(pool,room,pin+'.json'),path.join(dest,pin+'.json'))
      forecasts[pin]=read(pin)
    }
  }
}
save('pins.json',pins)
save('fari.json',forecasts)
