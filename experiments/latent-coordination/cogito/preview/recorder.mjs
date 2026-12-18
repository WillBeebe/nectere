// Record one two-second mono buffer. Never route the microphone to the speakers.
class CaptureDigit extends AudioWorkletProcessor {
  constructor() {
    super();
    this.data = new Float32Array(2 * sampleRate);
    this.cursor = 0;
  }
  process(inputs) {
    const channel = inputs[0]?.[0];
    if (!channel) return true;
    const block = channel.subarray(0,this.data.length-this.cursor);
    this.data.set(block,this.cursor);
    this.cursor += block.length;
    if (this.cursor < this.data.length) return true;
    this.port.postMessage(this.data,[this.data.buffer]);
    return false;
  }
}
registerProcessor('capture-digit',CaptureDigit);
