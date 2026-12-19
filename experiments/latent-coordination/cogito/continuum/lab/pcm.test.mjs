import test from 'node:test'
import assert from 'node:assert/strict'
import {SpeechPCM,pcm16} from './web/pcm.js'

function convert(samples,rate,chunk){
 const values=[]
 const pcm=new SpeechPCM(rate,v=>values.push(pcm16(v)))
 for(let i=0;i<samples.length;i+=chunk)pcm.push(samples.subarray(i,i+chunk))
 return values
}

for(const rate of [16000,44100,48000]){
 test('one second at '+rate+' Hz produces 50 complete 20 ms frames',()=>{
  const input=Float32Array.from({length:rate},(_,i)=>.5*Math.sin(2*Math.PI*440*i/rate))
  const whole=convert(input,rate,rate)
  assert.equal(whole.length,320*50)
  assert.deepEqual(convert(input,rate,128),whole)
  assert.deepEqual(convert(input,rate,73),whole)
  if(rate===16000)assert.deepEqual(whole,Array.from(input,pcm16))
  else assert.ok(Math.max(...whole)>16000)
 })
}
test('downsampling averages the interval and clips instead of wrapping',()=>{
 assert.deepEqual(convert(Float32Array.of(1,0,-1,2,2,2,-2,-2,-2),48000,2),[0,32767,-32768])
 assert.throws(()=>new SpeechPCM(0,()=>{}),RangeError)
})
