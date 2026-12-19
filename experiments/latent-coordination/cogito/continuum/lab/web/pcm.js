// The recognizer expects 16 kHz regardless of the device audio clock.
// Integrate each output interval using integer time units. Carry the last
// fractional sample across worklet calls, including at 44.1 kHz.
export class SpeechPCM {
 constructor(rate,emit){
  if(!Number.isFinite(rate)||rate<=0)throw RangeError('Invalid audio rate')
  this.rate=rate
  this.emit=emit
  this.left=rate
  this.sum=0
 }
 push(samples){
  if(this.rate===16000){
   for(const v of samples)this.emit(v)
   return
  }
  for(const v of samples){
   let width=16000
   while(width>0){
    const overlap=Math.min(this.left,width)
    this.sum+=v*overlap
    this.left-=overlap
    width-=overlap
    if(this.left===0){
     this.emit(this.sum/this.rate)
     this.sum=0
     this.left=this.rate
    }
   }
  }
 }
}

export function pcm16(v){
 return Math.max(-32768,Math.min(32767,Math.round(v*32768)))
}
