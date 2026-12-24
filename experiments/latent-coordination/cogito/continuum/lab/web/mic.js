import {SpeechPCM,pcm16} from './pcm.js'

class PCM extends AudioWorkletProcessor {
 constructor(){
  super()
  this.frame=new Int16Array(320)
  this.n=0
  this.converter=new SpeechPCM(sampleRate,v=>{
   this.frame[this.n++]=pcm16(v)
   if(this.n===this.frame.length){
    const out=this.frame
    this.frame=new Int16Array(320)
    this.n=0
    this.port.postMessage(out,[out.buffer])
   }
  })
 }
 process(inputs){
  const input=inputs[0][0]
  if(input)this.converter.push(input)
  return true
 }
}
registerProcessor('pcm',PCM)
