// A new set of boards. Freeze the predictor before picking a branch to study.
// Both arms ask the teacher about exactly one alternative per board.
'use strict'
const fs = require('node:fs')
const assert = require('node:assert/strict')
const {create,play,view,score} = require('./positions.cjs')
const snapshot = require('./snapshot.cjs')()
const seen = new Set(['train','dev','test'].flatMap(s =>
  JSON.parse(fs.readFileSync('build/'+s+'.json')).rows.map(r=>r.key)))
const g = create()
snapshot.install(g)
g.loadModel()
function move(m) {
  const prior = g.prior(m)
  const reply = g.assess(Math.floor(m/64),m%64,g.toMove())
  return {m,prior,reply,x:Array.from({length:48}, (_,i)=>g.channel(i))}
}
for (const [split,seed,n] of [['check',411357,1024],['validation',593114,256],['learn',777213,4096]]) {
  const rows = []
  let state = seed
  const roll = max => Math.floor((state=state*16807%2147483647)/2147483647*max)
  const start = Date.now()
  let games = 0
  while (rows.length < n) {
    g.start()
    games++
    const steps = 12+roll(40)
    for (let i=0; i<steps && !g.result(); i++) {
      if (roll(2)===0) play(g,g.moveAt(roll(g.options())))
      else assert.equal(g.playBoth(),1)
    }
    if (g.result() || g.options() < 3 || seen.has(view(g))) continue
    const key = view(g)
    seen.add(key)
    const moves = Array.from({length:g.options()}, (_,i) => move(g.moveAt(i)))
    const best = moves.reduce((a,b) => a.prior+4*a.reply >= b.prior+4*b.reply ? a : b)
    const alts = moves.filter(x => x!==best)
    const random = alts[roll(alts.length)]
    const weakest = alts.reduce((a,b)=> a.reply <= b.reply ? a : b)
    if (split === 'learn') {
      const arm = [best,random,weakest]
      const labels = arm.map(x=>score(g,x.m,4))
      rows.push({x:arm.map(x=>x.x), labels, same:random===weakest})
    } else {
      // Independently judge one uniform pair, not necessarily the chosen move.
      const i = roll(moves.length)
      const pair = [moves[i], moves[(i+1+roll(moves.length-1))%moves.length]]
      const labels = pair.map(x=>score(g,x.m,5))
      if (labels[0]!==labels[1]) rows.push({x:pair.map(x=>x.x),labels,reply:pair.map(x=>x.reply)})
    }
    assert.equal(view(g),key)
    if (rows.length%1024===0) console.log(split, rows.length, Date.now()-start)
  }
  fs.writeFileSync('build/branches-'+split+'.json',JSON.stringify({seed,games,rows})+'\n')
}
