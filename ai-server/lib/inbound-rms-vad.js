'use strict';

/**
 * Local VAD on inbound PCM16 RMS only (telephony barge-in / turn detection).
 * Hard interrupt: no debounce while assistant is audible.
 * Soft speech start: debounce 150–300 ms above threshold.
 */

function rmsPcm16(samples) {
  if (!samples || !samples.length) return 0;
  let sum = 0;
  for (let i = 0; i < samples.length; i++) sum += samples[i] * samples[i];
  return Math.sqrt(sum / samples.length);
}

class InboundRmsVad {
  /**
   * @param {object} opts
   * @param {number} opts.rmsThreshold
   * @param {number} opts.debounceMs — speech start debounce (150–300)
   * @param {number} opts.silenceMs — speech end after RMS below threshold
   * @param {number} opts.hardMinFrames — consecutive loud frames for hard barge (default 1 = 20 ms)
   */
  constructor(opts = {}) {
    this.rmsThreshold = Number(opts.rmsThreshold) || 550;
    this.debounceMs = Math.max(150, Math.min(300, Number(opts.debounceMs) || 200));
    this.silenceMs = Math.max(200, Number(opts.silenceMs) || 700);
    this.hardMinFrames = Math.max(1, Number(opts.hardMinFrames) || 1);

    this._aboveSince = null;
    this._belowSince = null;
    this._speechActive = false;
    this._speechStartAt = 0;
    this._hardFrames = 0;
    this._bargeArmed = true;
  }

  isSpeechActive() {
    return this._speechActive;
  }

  getSpeechStartAt() {
    return this._speechStartAt;
  }

  reset() {
    this._aboveSince = null;
    this._belowSince = null;
    this._speechActive = false;
    this._speechStartAt = 0;
    this._hardFrames = 0;
    this._bargeArmed = true;
  }

  /**
   * @param {Int16Array|number[]} pcm16 one 20 ms frame @ 16 kHz
   * @param {number} nowMs Date.now()
   * @param {boolean} aiAudible assistant TTS in flight or buffered
   * @returns {{ rms: number, events: Array<{ type: string, rms: number, at: number, speechStartAt?: number }> }}
   */
  processFrame(pcm16, nowMs, aiAudible) {
    const rms = rmsPcm16(pcm16);
    const events = [];
    const above = rms >= this.rmsThreshold;

    if (above) {
      this._belowSince = null;

      if (aiAudible && this._bargeArmed) {
        this._hardFrames++;
        if (this._hardFrames >= this.hardMinFrames) {
          this._hardFrames = 0;
          this._bargeArmed = false;
          if (!this._speechActive) {
            this._speechActive = true;
            this._speechStartAt = nowMs;
            events.push({ type: 'speech_start', rms, at: nowMs, speechStartAt: nowMs });
          }
          events.push({
            type: 'barge_hard',
            rms,
            at: nowMs,
            speechStartAt: this._speechStartAt
          });
        }
      } else if (!aiAudible) {
        this._hardFrames = 0;
        if (!this._speechActive) {
          if (this._aboveSince == null) this._aboveSince = nowMs;
          if (nowMs - this._aboveSince >= this.debounceMs) {
            this._speechActive = true;
            this._speechStartAt = nowMs;
            events.push({ type: 'speech_start', rms, at: nowMs, speechStartAt: nowMs });
          }
        }
      }
    } else {
      this._aboveSince = null;
      this._hardFrames = 0;
      if (!aiAudible) this._bargeArmed = true;

      if (this._speechActive) {
        if (this._belowSince == null) this._belowSince = nowMs;
        if (nowMs - this._belowSince >= this.silenceMs) {
          const speechStartAt = this._speechStartAt;
          this._speechActive = false;
          this._speechStartAt = 0;
          this._belowSince = null;
          events.push({ type: 'speech_stop', rms, at: nowMs, speechStartAt });
        }
      } else {
        this._belowSince = null;
      }
    }

    return { rms, events };
  }
}

module.exports = { InboundRmsVad, rmsPcm16 };
