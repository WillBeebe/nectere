// Paired openings. The experiment has no effect on the shipping opponent.
'use strict'
const {create,view,play} = require('./positions.cjs')
const policy = require('./snapshot.cjs')(process.argv[2])
const fs = require('node:fs')
const assert = require('node:assert/strict')
const embedded = require('./build/player.cjs')
let state = 897311
const roll = n => Math.floor(((state = state * 16807 % 2147483647) / 2147483647) * n)
const known = new Set(['train','dev','test'].flatMap(s =>
  JSON.parse(fs.readFileSync('build/'+s+'.json')).rows.map(r=>r.key)))
function sample(count) {
  const openings = new Map()
  while (openings.size < count) {
    const g = create()
    const path = []
    for (let k=0; k<10; k++) {
      const m = g.moveAt(roll(g.options()))
      path.push(m)
      play(g,m)
    }
    if (!known.has(view(g))) openings.set(view(g),path)
  }
  return openings
}
const openings = sample(128)
function rank(g, plus) {
  let best = -Infinity, choice
  g.loadModel()
  for (let k=0;k<g.options();k++) {
    const m = g.moveAt(k)
    const look = plus ? g.assess(Math.floor(m/64),m%64,g.toMove()) : 0
    const value = g.prior(m) + 4 * look
    if (value > best) {
      best = value
      choice = m
    }
  }
  return choice
}
function run(path, side, plus, direct = false) {
  const g = create()
  policy.install(g)
  for (const m of path) play(g,m)
  let moves = 0
  while (!g.result() && moves++ < 400) {
    if (g.toMove() === side) play(g,rank(g,plus))
    else if (direct) play(g,rank(g,false))
    else assert.equal(g.playBoth(),1)
  }
  return g.result() === 3 ? 'draw' : g.result() === side ? 'win' : g.result() ? 'loss' : 'cap'
}
const results = {openings:openings.size, sha256:policy.meta.sha256}
for (const plus of [false,true]) {
  const counts = {win:0,draw:0,loss:0,cap:0}
  for (const path of openings.values()) for (const side of [1,-1]) counts[run(path,side,plus)]++
  results[plus?'withSearch':'scorer'] = counts
}
// Same learned scorer on both sides. The only difference is reply search.
function directMatch(boards) {
  const direct = {win:0,draw:0,loss:0,cap:0}
  const pairs = {better:0,even:0,worse:0}
  for (const path of boards.values()) {
    let margin = 0
    for (const side of [1,-1]) {
      const outcome = run(path,side,true,true)
      direct[outcome]++
      margin += Number(outcome === 'win') - Number(outcome === 'loss')
    }
    pairs[margin > 0 ? 'better' : margin < 0 ? 'worse' : 'even']++
  }
  return {games:direct, pairs}
}
results.initial = directMatch(openings)
for (const key of openings.keys()) known.add(key)
state = 6899123
results.confirmation = directMatch(sample(1024))
// Compare the actual browser player to the separately loaded snapshot.
for (const plus of [true,false]) for (const side of [1,-1]) {
  const a = embedded(), b = create()
  if (!plus) a.toggleSearch()
  a.begin(1,-side)
  policy.install(b)
  let moves = 0
  while (!b.result() && moves++ < 400) {
    if (b.toMove() === side) {
      assert.equal(a.bot(),1)
      play(b,rank(b,plus))
    } else {
      assert.equal(b.playBoth(),1)
      play(a,b.previous())
    }
    for (let i=0;i<64;i++) assert.equal(a.piece(i),b.piece(i))
  }
  assert.ok(b.result())
}
console.log(results)
fs.writeFileSync('build/matches.json',JSON.stringify(results,null,2)+'\n')
