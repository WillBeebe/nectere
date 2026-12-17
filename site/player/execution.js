'use strict';

// The compiler emits a step before continuing an instruction. Reading the
// next item from this generator releases that instruction on the local runner.
class FariRun {
  controller = new AbortController();
  skipping = false;
  steps = 0;
  paused = false;

  async *events(source, decision) {
    const signal = this.controller.signal;
    const response = await fetch('/api/run', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ source, decision }), signal,
    });
    if (!response.ok) throw new Error(await response.text());
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let pending = '', id, actors;
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) throw new Error('The local runner disconnected.');
      pending += chunk.value;
      const lines = pending.split('\n');
      pending = lines.pop();
      for (const line of lines) {
        signal.throwIfAborted();
        const event = JSON.parse(line);
        if (event.error) throw new Error(event.error);
        if (event.done) return;
        if (event.id) {
          ({ id, actors } = event);
          continue;
        }
        const message = event.text.startsWith('{') ? JSON.parse(event.text) : event.text;
        yield message;
        // Concurrent actors keep their native deadlines and never wait on the UI.
        if (message.step && !actors) {
          const next = await fetch('/api/next/' + id, { method: 'POST', signal });
          if (!next.ok) throw new Error(await next.text());
        }
      }
    }
  }

  setPaused(paused) {
    this.paused = paused;
    if (!paused) this.wake?.();
  }

  forward() {
    this.skipping = true;
    this.setPaused(false);
  }

  stop() {
    this.controller.abort();
    this.wake?.();
  }

  async hold(ms, speed) {
    while (!this.skipping && (ms > 0 || this.paused)) {
      this.controller.signal.throwIfAborted();
      if (this.paused) {
        await new Promise(resolve => { this.wake = resolve; });
        this.wake = null;
      } else {
        const before = performance.now();
        await new Promise(resolve => setTimeout(resolve, Math.min(25, ms / speed())));
        ms -= (performance.now() - before) * speed();
      }
    }
    this.controller.signal.throwIfAborted();
  }
}

if (typeof module !== 'undefined' && module.exports) module.exports = FariRun;
