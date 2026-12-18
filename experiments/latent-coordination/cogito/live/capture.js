// Average each input interval into 16 kHz PCM16, preserving fractional samples
// across Web Audio blocks (e.g. a 44.1 kHz device). Only the live turn is sent.
class SpeechCapture extends AudioWorkletProcessor {
  constructor() {
    super();
    this.window = sampleRate / 16000;
    this.space = this.window;
    this.integral = 0;
    this.bytes = new DataView(new ArrayBuffer(1280));
    this.cursor = 0;
    this.done = false;
    this.port.onmessage = () => {
      this.done = true;
      if (this.cursor) this.flush();
      this.port.postMessage(null);
    };
  }
  flush() {
    const pcm = this.bytes.buffer.slice(0, this.cursor);
    this.port.postMessage(pcm, [pcm]);
    this.cursor = 0;
  }
  process(inputs) {
    if (this.done) return false;
    const samples = inputs[0]?.[0];
    if (!samples) return true;
    for (const value of samples) {
      let remaining = 1;
      while (remaining > 1e-8) {
        const weight = Math.min(remaining, this.space);
        this.integral += weight * value;
        remaining -= weight;
        this.space -= weight;
        if (this.space < 1e-8) {
          const x = Math.max(-1, Math.min(1, this.integral / this.window));
          this.bytes.setInt16(this.cursor, Math.round(32767 * x), true);
          this.cursor += 2;
          this.integral = 0;
          this.space = this.window;
          if (this.cursor === this.bytes.byteLength) this.flush();
        }
      }
    }
    return true;
  }
}
registerProcessor('speech-input', SpeechCapture);
