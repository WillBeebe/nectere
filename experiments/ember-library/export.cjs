// Generate a standalone Fari game. Group four constants per call to stay
// within the game target's source statement limit.
'use strict'
const fs = require('node:fs')
const path = require('node:path')
const {execFileSync} = require('node:child_process')
const snapshot = require('./snapshot.cjs')
const policy = snapshot(process.argv[2])
const game = process.env.GAME || '../../../fari/games/checkers'
const file = f => fs.readFileSync(path.join(game,f),'utf8')
const source = f => fs.readFileSync(f+'.fari','utf8')
const compile = (target,p) => execFileSync(path.join(game,'build/faric'),[target,p],{encoding:'utf8'})
function constants(policy) {
  const fill = ['fn block(i, a, b, c, d)', '    call install(i, a)', '    call install(i + 1, b)',
    '    call install(i + 2, c)', '    call install(i + 3, d)', 'end', 'fn loadSnapshot()']
  const literal = w => w.toFixed(16)
  for(let i=0;i<5248;i+=4) {
    fill.push('    call block('+i+', '+policy.weights.slice(i,i+4).map(literal).join(', ')+')')
  }
  fill.push('    call install(5248, '+literal(policy.weights[5248])+')', 'end')
  return fill.join('\n')
}
const scene = file('scene.fari').replace('Fari Games','Ember · '+policy.meta.actors.toLocaleString('en-US')+' lessons')
  .replace('    set mode = versus', '    set look = nextLook\n    set mode = versus')
  .replace('    set confirm = which == 1', '    set nextLook = look\n    set confirm = which == 1')
  .replace('                node button primary\n                    text "Play as red"', `                node button
                    pressed nextLook
                    click toggleSearch()
                    node span
                        show nextLook
                        text "Look ahead · On"
                    end
                    node span
                        show !nextLook
                        text "Look ahead · Off"
                    end
                end
                node button primary
                    text "Play as red"`)
const search = file('opponent.fari').split('fn thinking()')[0]
const src = [file('rules.fari'),file('features.fari'),file('weights.fari'),search,source('policy'),constants(policy),source('player'),scene]
fs.writeFileSync('build/player.fari',src.join('\n'))
const js = compile('game','build/player.fari')
const css = compile('css',path.join(game,'theme.fari'))
fs.writeFileSync('build/player.cjs',js)
fs.writeFileSync('build/Ember.html','<!doctype html><html lang="en"><meta charset="utf-8">'+
  '<meta name="viewport" content="width=device-width,initial-scale=1"><title>Ember · Fari Checkers</title>'+
  '<style>'+css+'</style><body><script>'+js+'</script></body></html>\n')
// Reuse the identical trained player in the interactive worked example.
const lesson = [...src.slice(0,-1),source('lesson')].join('\n').replace('fn start()', 'fn resetBoard()')
fs.writeFileSync('build/lesson.fari',lesson)
const lessonJS = compile('game','build/lesson.fari')
fs.writeFileSync('build/lesson.cjs',lessonJS)
fs.writeFileSync('build/Lookahead.html','<!doctype html><html lang="en"><meta charset="utf-8">'+
  '<meta name="viewport" content="width=device-width,initial-scale=1"><title>One move ahead · Ember</title>'+
  '<style>'+css+'</style><body><script>'+lessonJS+'</script></body></html>\n')
const assert = require('node:assert/strict')
const demo = require('./build/lesson.cjs')()
demo.lesson(1)
assert.equal(demo.piece(46),1)
assert.equal(demo.legal(39,53),1)
demo.lesson(2)
assert.equal(demo.piece(46),0)
assert.equal(demo.piece(53),-1)
demo.lesson(3)
assert.equal(demo.piece(44),1)
assert.equal(demo.piece(53),1)
if (process.argv[3]) {
  const next = snapshot(process.argv[3])
  assert.equal(next.meta.parent,policy.meta.sha256)
  const player = source('player')
    .replace('var value = prior(code)', 'var value = prior(code)\n            set value = value + correction()\n            set estimates(k) = value')
    .replace('set value = value + 4 * assess(floor(code / 64), code % 64, turn)',
      'set estimates(k) = assess(floor(code / 64), code % 64, turn)\n                set value = value + 4 * estimates(k)')
    .replace('    return advance(', '    call study(pick)\n    return advance(')
  const practiceScene = scene.replace('    set look = nextLook', '    call nextRound()\n    set look = nextLook')
    .replace(/Ember · [0-9,]+ lessons/,'Ember · {learned} studied')
    .replace('Choose a side against Ember or play with a friend. Red moves first.',
      'Ember will use {learned} lessons this round. Reload to clear this tab’s practice.')
    .replace('Red starts. Move diagonally', 'Ember studies two possible moves before playing. It applies lessons when you start a new round. Red starts. Move diagonally')
  const practice = [...src.slice(0,-3),constants(next),source('practice'),player,practiceScene].join('\n')
  fs.writeFileSync('build/practice.fari', practice)
  const script = compile('game','build/practice.fari')
  fs.writeFileSync('build/practice.cjs',script)
  fs.writeFileSync('build/Practice.html','<!doctype html><html lang="en"><meta charset="utf-8">'+
    '<meta name="viewport" content="width=device-width,initial-scale=1"><title>Ember · Practice</title>'+
    '<style>'+css+'</style><body><script>'+script+'</script></body></html>\n')
}
