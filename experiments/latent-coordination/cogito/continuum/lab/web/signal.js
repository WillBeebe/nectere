// Idle filaments render once on load/resize and suspend rAF while idle.
// Spatial Gaussian envelopes and gradients are precomputed per resize (~15x less CPU).
export function signal(canvas){
 const g=canvas.getContext('2d'),reduced=matchMedia('(prefers-reduced-motion: reduce)')
 const peaks=new Float32Array(120)
 let last=0,live=false,drawn=false,raf=0
 let lutW=0,lutH=0,lutN=0,colors=null
 let xPos,lEnv,cEnv,rEnv,winEnv,px25,px31,px26,px22,volBuf
 const {sin,cos,exp,sqrt}=Math

 function buildLUT(w,h){
  lutW=w;lutH=h
  lutN=Math.min(w,420)
  const len=lutN+1
  xPos=new Float32Array(len)
  lEnv=new Float32Array(len)
  cEnv=new Float32Array(len)
  rEnv=new Float32Array(len)
  winEnv=new Float32Array(len)
  px25=new Float32Array(len)
  px31=new Float32Array(len)
  px26=new Float32Array(len)
  px22=new Float32Array(len)
  volBuf=new Float32Array(len)
  for(let j=0;j<=lutN;j++){
   const x=j/lutN
   xPos[j]=w*x
   lEnv[j]=.77*exp(-((x-.245)**2)*51)
   cEnv[j]=exp(-((x-.5)**2)*50)
   rEnv[j]=.85*exp(-((x-.755)**2)*49)
   const s=sin(Math.PI*x)
   winEnv[j]=.15*s*s
   px25[j]=25*x;px31[j]=31*x;px26[j]=26*x;px22[j]=22*x
  }
  colors=g.createLinearGradient(0,0,w,0)
  for(const [x,c] of [[0,'#a34948'],[.2,'#ffad7e'],[.35,'#ffd4a0'],[.47,'#afffe1'],[.60,'#62e9dd'],[.72,'#88b9f7'],[.82,'#b7a0ff'],[1,'#733ebd']])colors.addColorStop(x,c)
 }

 function schedule(){
  if(!raf)raf=requestAnimationFrame(draw)
 }

 function draw(ms){
  raf=0
  if(document.hidden)return
  if(live&&ms-last<52){schedule();return}
  last=ms
  const scale=Math.min(devicePixelRatio||1,2),w=canvas.clientWidth,h=canvas.clientHeight
  if(!w||!h){if(live)schedule();return}
  const cw=Math.round(w*scale),ch=Math.round(h*scale)
  if(canvas.width!==cw||canvas.height!==ch||lutW!==w||lutH!==h){
   canvas.width=cw;canvas.height=ch
   buildLUT(w,h)
  }
  drawn=true
  g.setTransform(scale,0,0,scale,0,h*scale*.5)
  g.clearRect(0,-h/2,w,h)
  const n=lutN,amp=h*.39
  for(let j=0;j<=n;j++){
   if(!live){volBuf[j]=amp;continue}
   const pos=119*(j/n),p=pos|0
   const v=peaks[p]+((peaks[p+1]||0)-peaks[p])*(pos-p)
   volBuf[j]=amp*(.12+.93*sqrt(v))
  }
  const t=ms*.00075,t59=t*.59,t56=t*.56,t48=t*.48,t96=t*.96
  g.globalCompositeOperation='lighter'
  g.lineWidth=.85;g.strokeStyle=colors
  for(let i=0;i<44;i++){
   const a=i/43-.5
   const a3=3*a+t59,a4=-4*a-t56,a5=5*a+t48,a7=7*a+t96
   g.globalAlpha=.16+.2*cos(4*a)**2
   g.beginPath()
   for(let j=0;j<=n;j++){
    const wave=lEnv[j]*sin(px25[j]+a3)+cEnv[j]*cos(px31[j]+a4)+rEnv[j]*sin(px26[j]+a5)
    const y=volBuf[j]*(wave+winEnv[j]*sin(px22[j]+a7))
    if(!j)g.moveTo(0,y);else g.lineTo(xPos[j],y)
   }
   g.stroke()
  }
  if(live){
   g.fillStyle=colors;g.globalAlpha=.56
   for(let j=0;j<120;j++){const b=1+peaks[j]*amp;g.fillRect(j*w/119,-b,1.8,2*b)}
  }
  g.globalCompositeOperation='source-over';g.globalAlpha=1
  if(live&&!reduced.matches)schedule()
 }

 addEventListener('resize',()=>{drawn=false;schedule()})
 schedule()
 return {
  feed(frame){
   if(!live)peaks.fill(0)
   live=true
   let sum=0;for(let i=0;i<frame.length;i++)sum+=frame[i]*frame[i]
   peaks.copyWithin(0,1);peaks[119]=Math.min(1,sqrt(sum/frame.length)/3900)
   schedule()
  },
  idle(){
   live=false;drawn=false
   schedule()
  }
 }
}
