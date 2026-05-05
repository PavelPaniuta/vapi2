'use strict';

/**
 * PCM16LE mono, фиксированный кадр 20 ms. Конец высказывания: тишина ≥ silenceMs после речи
 * или длина речи ≥ maxMs.
 */
class UtteranceAssembler {
  constructor({ frameBytes, silenceMs, maxMs, rmsThreshold }) {
    this.frameBytes = frameBytes;
    this.silenceMs = silenceMs;
    this.maxMs = maxMs;
    this.rmsThreshold = rmsThreshold;
    this.partial = Buffer.alloc(0);
    this.segment = [];
    this.inSpeech = false;
    this.silenceAfterSpeechMs = 0;
    this.speechMs = 0;
  }

  _rmsFrame(pcmFrame) {
    const n = Math.floor(pcmFrame.length / 2);
    if (n <= 0) return 0;
    let s = 0;
    for (let i = 0; i < n; i++) {
      const x = pcmFrame.readInt16LE(i * 2);
      s += x * x;
    }
    return Math.sqrt(s / n);
  }

  /** @returns {Buffer|null} */
  push(chunk) {
    const fb = this.frameBytes;
    this.partial = Buffer.concat([this.partial, chunk]);
    while (this.partial.length >= fb) {
      const frame = this.partial.subarray(0, fb);
      this.partial = Buffer.from(this.partial.subarray(fb));
      const rms = this._rmsFrame(frame);
      const speech = rms >= this.rmsThreshold;

      if (speech) {
        if (!this.inSpeech) {
          this.segment = [];
          this.speechMs = 0;
        }
        this.inSpeech = true;
        this.silenceAfterSpeechMs = 0;
        this.segment.push(Buffer.from(frame));
        this.speechMs += 20;
        if (this.speechMs >= this.maxMs) {
          const u = Buffer.concat(this.segment);
          this.segment = [];
          this.inSpeech = false;
          this.speechMs = 0;
          return u.length >= fb ? u : null;
        }
      } else {
        if (this.inSpeech) {
          this.silenceAfterSpeechMs += 20;
          if (this.silenceAfterSpeechMs >= this.silenceMs) {
            const u = Buffer.concat(this.segment);
            this.segment = [];
            this.inSpeech = false;
            this.silenceAfterSpeechMs = 0;
            this.speechMs = 0;
            return u.length >= fb ? u : null;
          }
        }
      }
    }
    return null;
  }

  reset() {
    this.partial = Buffer.alloc(0);
    this.segment = [];
    this.inSpeech = false;
    this.silenceAfterSpeechMs = 0;
    this.speechMs = 0;
  }
}

module.exports = { UtteranceAssembler };
