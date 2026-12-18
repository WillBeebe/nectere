// Generate independent, seeded checkers tasks using the compiled Fari engine.
'use strict'
const create = require('./build/library.cjs')
const assert = require('node:assert/strict')
const fs = require('node:fs')
function play(g, m) {
  assert.equal(g.advance(Math.floor(m / 64), m % 64), 1)
}
function minimax(g, depth, slot, alpha = -Infinity, beta = Infinity) {
  if (g.result() || depth === 0) return g.balance()
  const side = g.toMove()
  g.remember(slot)
  let v = -Infinity * side
  for (let k = 0; k < g.options(); k++) {
    play(g, g.moveAt(k))
    const child = minimax(g, depth - Number(side !== g.toMove()), slot + 1, alpha, beta)
    g.recall(slot)
    if (side > 0) {
      v = Math.max(v, child)
      alpha = Math.max(alpha, v)
    } else {
      v = Math.min(v, child)
      beta = Math.min(beta, v)
    }
    if (alpha >= beta) break
  }
  return v === 0 ? 0 : v
}
function score(g, code, depth) {
  const side = g.toMove()
  g.remember(0)
  play(g, code)
  const v = side * minimax(g, depth - Number(side !== g.toMove()), 1)
  g.recall(0)
  return v === 0 ? 0 : v
}
function position(g) {
  return Array.from({length:64}, (_, i) => g.piece(i))
}
function view(g) {
  const side = g.toMove()
  const p = position(g)
  return (side === 1 ? p : p.reverse().map(x => -x)).map(x => 'Kk.mM'[x+2]).join('')
}
function generate(spec) {
  const seen = new Set()
  for (const [split, target, depth, start] of spec) {
    let state = start, actor = 0, ties = 0, duplicates = 0
    const roll = n => Math.floor(((state = state * 16807 % 2147483647) / 2147483647) * n)
    const out = []
    const then = Date.now()
    while (out.length < target) {
      const g = create()
      const seed = state
      const steps = 10 + roll(44)
      actor++
      g.start()
      const path = []
      for (let k = 0; k < steps && !g.result(); k++) {
        if (roll(4) === 0) assert.equal(g.playBoth(), 1)
        else play(g, g.moveAt(roll(g.options())))
        path.push(g.previous())
      }
      if (g.result() || g.options() < 2) continue
      const key = view(g)
      if (seen.has(key)) {
        duplicates++
        continue
      }
      seen.add(key)
      const i = roll(g.options())
      const j = (i + 1 + roll(g.options()-1)) % g.options()
      const pair = [g.moveAt(i),g.moveAt(j)]
      const scores = pair.map(m => score(g,m,depth))
      if (scores[0] === scores[1]) {
        ties++
        continue
      }
      const teacher = depth === 4 ? scores : pair.map(m => score(g,m,4))
      const x = pair.map(m => {
        g.encodeMove(m)
        return Array.from({length:48}, (_, n) => g.channel(n))
      })
      assert.equal(view(g),key)
      out.push({actor,seed,key,side:g.toMove(),path,pair,scores,teacher,x})
      if (out.length % 4096 === 0) console.error(split, out.length, Date.now()-then)
    }
    const meta = {split,depth,start,target,actor,ties,duplicates}
    fs.writeFileSync('build/'+split+'.json',JSON.stringify({meta,rows:out})+'\n')
    console.error(meta,Date.now()-then)
  }
}
if (require.main === module) {
  generate(process.argv[2] === 'smoke' ? [['smoke',16,5,219]] :
    [['dev',96,5,2411], ['test',256,5,9362], ['train',32768,4,63111]])
}
module.exports = {play,score,view,create}
