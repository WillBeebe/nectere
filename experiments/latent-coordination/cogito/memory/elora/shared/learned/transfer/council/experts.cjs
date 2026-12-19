// Independent game memories. Send a prediction and counts, never board states.
'use strict'
const fs=require('node:fs'),path=require('node:path'),z=require('node:zlib'),assert=require('node:assert/strict')
const M=require(path.resolve(process.env.MEMORIA,'memory.cjs'))
const root=process.argv[2], names=['chess','checkers','fleet','four']
const read=n=>z.gunzipSync(fs.readFileSync('evidence/train'+n+'.txt.gz')).toString().trim().split('\n')
function teach(lines,id) {
  const events=[[],[]]
  for (const row of lines) {
    const [seed,outcome,plies,cap,codes]=row.split(' ')
    for(let k=0;k<18;k++) if(codes[k] !== '0')
      events[+codes[k]-1].push([Math.floor(k%9/3), k%3,1+(k<9?1:-1)*outcome])
  }
  const readers=events.map((ev,a)=>{
    const name=id+(a?'_plan':'_now')
    const packets=[]
    for(let i=0;i+12<=ev.length;i+=12) {
      const w=M.writer(name,'batch'+i/12)
      for(let j=i;j<i+12;j++)w.observe(...ev[j])
      packets.push(w.finish())
    }
    return M.reader(root,name,M.publish(root,name,packets))
  })
  function answer(ctx) {
    const qs=readers.map(r=>r.query(Math.floor(ctx/3),ctx%3))
    const counts=qs.map(q=>q.counts.reduce((x,y)=>x+y,0))
    const points=qs.map(q=>q.probs[2]+q.probs[1]/2)
    const advantage=points[1]-points[0]
    return {context:ctx,advantage,counts,vote:Math.sign(advantage)}
  }
  return {versions:readers.map(r=>r.version),answer}
}
const experts=names.map((n,i)=>teach(read(i).slice(0,10000),n))
const calibration=names.slice(0,2).map((n,i)=>teach(read(i).slice(10000),'history_'+n))
const replies=[]
for(let c=0;c<9;c++) {
  replies.push({question:c,advice:experts.map(e=>e.answer(c)),calibration:calibration.map(e=>e.answer(c))})
}
const versions=[...experts,...calibration].map(e=>e.versions)
fs.writeFileSync(path.join(root,'advice.json'),JSON.stringify({names,versions,replies},null,2)+'\n')
