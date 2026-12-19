// Idle filaments are illustrative. During capture each column responds to a
// 20 ms block of PCM. The newest block enters at the right edge.
export function signal(canvas){
 const g=canvas.getContext('2d'),reduced=matchMedia('(prefers-reduced-motion: reduce)')
 const peaks=new Float32Array(120)
 let last=0,live=false,drawn=false
 const {sin,cos,exp}=Math
 function draw(ms){
  requestAnimationFrame(draw)
  if(document.hidden||ms-last<52||reduced.matches&&drawn&&!live)return
  last=ms
  const scale=Math.min(devicePixelRatio||1,2),w=canvas.clientWidth,h=canvas.clientHeight
  if(!w||!h)return
  if(canvas.width!==Math.round(w*scale)||canvas.height!==Math.round(h*scale)){
   canvas.width=Math.round(w*scale);canvas.height=Math.round(h*scale)
  }
  drawn=true;g.setTransform(scale,0,0,scale,0,h*scale*.5);g.clearRect(0,-h/2,w,h)
  const t=ms*.00075
  const colors=g.createLinearGradient(0,0,w,0)
  for(const [x,c] of [[0,'#a34948'],[.2,'#ffad7e'],[.35,'#ffd4a0'],[.47,'#afffe1'],[.60,'#62e9dd'],[.72,'#88b9f7'],[.82,'#b7a0ff'],[1,'#733ebd']])colors.addColorStop(x,c)
  g.globalCompositeOperation='lighter'
  g.lineWidth=.85;g.strokeStyle=colors
  const n=Math.min(w,420)
  for(let i=0;i<44;i++){
   const a=i/43-.5
   g.globalAlpha=.16+.2*cos(4*a)**2
   g.beginPath()
   for(let j=0;j<=n;j++){
    const x=j/n
    const pos=119*x,p=Math.floor(pos)
    const v=peaks[p]+((peaks[p+1]||0)-peaks[p])*(pos-p)
    const vol=live?.12+.93*Math.sqrt(v):1
    const l=.77*exp(-((x-.245)**2)*51)
    const c=exp(-((x-.5)**2)*50)
    const r=.85*exp(-((x-.755)**2)*49)
    const wave=l*sin(25*x+3*a+t*.59)+c*cos(31*x-4*a-t*.56)+r*sin(26*x+5*a+t*.48)
    const y=h*.39*vol*(wave+.15*sin(22*x+7*a+t*.96)*sin(Math.PI*x)**2)
    if(!j)g.moveTo(0,y);else g.lineTo(w*x,y)
   }
   g.stroke()
  }
  if(live){
   g.fillStyle=colors;g.globalAlpha=.56
   for(let j=0;j<120;j++){const b=1+peaks[j]*h*.39;g.fillRect(j*w/119,-b,1.8,2*b)}
  }
  g.globalCompositeOperation='source-over';g.globalAlpha=1
 }
 requestAnimationFrame(draw)
 return {feed(frame){
   if(!live)peaks.fill(0)
   live=true
   let sum=0;for(const v of frame)sum+=v*v
   peaks.copyWithin(0,1);peaks[119]=Math.min(1,Math.sqrt(sum/frame.length)/3900)
 },idle(){live=false;drawn=false}}
}
