// The browser resamples the input to this context's 16 kHz rate.
class PCM extends AudioWorkletProcessor {
 constructor(){super();this.frame=new Int16Array(320);this.n=0}
 process(inputs){
  const input=inputs[0][0]
  if(input)for(const v of input){
   this.frame[this.n++]=Math.max(-32768,Math.min(32767,Math.round(v*32768)))
   if(this.n===this.frame.length){this.port.postMessage(this.frame);this.n=0}
  }
  return true
 }
}
registerProcessor('pcm',PCM)
