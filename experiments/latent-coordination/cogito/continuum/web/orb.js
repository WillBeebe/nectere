// A rotating, displaced shell of filaments. No external images or fonts.
export function orb(canvas) {
 const g=canvas.getContext('2d'), tau=2*Math.PI
 const reduce=matchMedia('(prefers-reduced-motion: reduce)')
 const {sin,cos}=Math
 let last=-100,prev,amp=0,level=0,seed=1793
 const rand=()=> (seed=(Math.imul(seed,1664525)+1013904223)>>>0)/4294967296
 const dots=Array.from({length:2800},()=>[rand()*tau,rand()*2-1,rand(),rand()])
 function paint(ms){
  requestAnimationFrame(paint)
  if(document.hidden||!canvas.offsetHeight||ms-last<48)return
  const warm=document.body.dataset.mind==='atlas'
  if(reduce.matches&&warm===prev)return
  last=ms;prev=warm
  const t=ms*.00034
  amp+=(level-amp)*.28
  const r=249+sin(2*t)*5+amp*22
  const rgb=warm?'254,133,78':'41,204,205'
  g.clearRect(0,0,800,800)
  g.save()
  g.translate(400,400)
  g.rotate(-.44+.07*sin(t*.6))
  const glow=g.createRadialGradient(0,0,0,0,0,397)
  for(const [p,a] of [[0,.045],[.38,.13],[.6,.23],[.74,.078],[1,0]])glow.addColorStop(p,'rgba('+rgb+','+a+')')
  g.fillStyle=glow;g.fillRect(-400,-400,800,800)
  g.globalCompositeOperation='lighter'
  function point(a,y,d=0){
   const lat=Math.sqrt(Math.max(0,1-y*y)),wave=sin(3*a+t+y*4)
   const rr=r*(1+.071*wave*lat+.043*cos(5*a-t*1.3+6*y)*lat+.033*sin(9*y+2*t)+.04*amp*cos(8*a+t*4))+d
   const u=lat*cos(a),v=lat*sin(a),twist=.46*sin(t+y*3)+.2
   const b=y+lat*.18*sin(2*a+y*5+t*.8)
   return [rr*(u*cos(twist)-b*sin(twist)),rr*(b*cos(twist)+u*sin(twist)),v]
  }
  const colors=warm?['#b04f6f','#ff7453','#ffc083','#ffede0']:['#406ba7','#4aaabc','#72eadd','#e3ffed']
  for(let j=0;j<114;j++){
   const y=2*j/114-1
   for(let side=0;side<2;side++){
    g.beginPath()
    for(let k=0;k<=112;k++){
     const a=k*Math.PI/112+side*Math.PI
     const [x,b]=point(a,y)
     if(!k)g.moveTo(x,b);else g.lineTo(x,b)
    }
    g.lineWidth=side?.86:1.32
    g.strokeStyle=colors[side?0:j%9===0?3:j<45?2:1]
    g.globalAlpha=side?.23:.34+.18*sin(y*14+t)**2
    g.stroke()
   }
  }
  for(const [angle,y,v,d] of dots){
   const [x,b,z]=point(angle+t*(v*.28+.1),y,Math.pow(d,9)*96+sin(v*260)*6)
   g.fillStyle=colors[v<.7?2:3]
   const rad=(1.3+v*1.55)*(1-.4*d)
   g.globalAlpha=(.42+z*.25)*(.85+.15*cos(4*t+v*14))
   g.fillRect(x,b,rad,rad)
  }
  g.restore()
 }
 requestAnimationFrame(paint)
 return v=>{level=v}
}
