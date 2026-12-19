import {SpeechPCM,pcm16} from './pcm.js'

class PCM extends AudioWorkletProcessor {
 constructor(){
  super()
  this.frame=new Int16Array(320)
  this.n=0
  this.converter=new SpeechPCM(sampleRate,v=>{
   this.frame[this.n++]=pcm16(v)
   if(this.n===this.frame.length){this.port.postMessage(this.frame);this.n=0}
  })
 }
 process(inputs){
  const input=inputs[0][0]
  if(input)this.converter.push(input)
  return true
 }
}
registerProcessor('pcm',PCM)
